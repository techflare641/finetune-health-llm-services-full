import os
import re
from io import BytesIO
import datetime
import calendar
from copy import deepcopy
from dateutil.parser import parser
from typing import List, Literal, Union

from pyspark import SparkFiles
from pyspark.sql import Row

from lxml import etree
from langchain_text_splitters import RecursiveCharacterTextSplitter

from helpers.settings import settings

class XMLArticleParser:
    """
    Parses XML articles in JATS format and structures their content into a JSON format.
    """

    @classmethod
    def _stringify_children(cls, node):
        """
        Filters and removes possible Nones in texts and tails
        ref: http://stackoverflow.com/questions/4624062/get-all-text-inside-a-tag-in-lxml
        """
        if node is None:
            return ''
        parts = [node.text, *(cls._stringify_children(c) for c in node.getchildren()), node.tail]
        return "".join(filter(None, parts))

    @classmethod
    def _remove_namespace(cls, tree) -> None:
        """
        Strip namespace from parsed XML
        """
        mml = "{http://www.w3.org/1998/Math/MathML}"
        for node in tree.iter():
            try:
                # do not remove namespace for MathML
                if node.tag.startswith(mml):
                    continue
                has_namespace = node.tag.startswith("{")
            except AttributeError:
                continue  # node.tag is not a string (node is a comment or similar)
            if has_namespace:
                node.tag = node.tag.split("}", 1)[1]

    @classmethod
    def _replace_mathml_with_latex(cls, doc):
        """ MathML to LaTeX conversion with XSLT 
        Replace MathML node with it's LaTex equivalent string
        """

        # https://tex.stackexchange.com/questions/255144/converting-mathml-to-latex-in-python-programming
        mml_tag = "{http://www.w3.org/1998/Math/MathML}math"
        mathml_nodes = doc.findall(f".//{mml_tag}")
        if not mathml_nodes:
            return doc

        xsl_dir = os.path.join(SparkFiles.getRootDirectory(), "xsl")
        if not os.path.exists(xsl_dir):
            xsl_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "xsl")
        xslt_file = os.path.join(xsl_dir, "mmltex.xsl")
        xslt = etree.parse(xslt_file)
        xslt_transformer = etree.XSLT(xslt)

        for mathml_node in mathml_nodes:
            mathml_xml_string = etree.tostring(mathml_node, with_tail=False)
            newdom = etree.fromstring(mathml_xml_string)
            latex = str(xslt_transformer(newdom))
            mathml_parent = mathml_node.getparent()
            if mathml_parent.tag == "inline-formula":
                latex = latex.replace("\\[", "$").replace("\\]", "$")
            mathml_parent.text = mathml_parent.text if mathml_parent.text is not None else ""
            mathml_parent.text += " " + (
                (latex + mathml_node.tail) if mathml_node.tail is not None else latex
            )
            mathml_parent.text = re.sub(r"[\n\t]", " ", mathml_parent.text)
            mathml_parent.text = re.sub(r" {3,}", " ", mathml_parent.text)
            mathml_parent.remove(mathml_node)
        return doc

    @classmethod
    def clean_xml(cls, xml_tree):
        """Clean the XML data by removing the namespace and removing the unnecessary tags"""

        # Remove the namespace
        cls._remove_namespace(xml_tree)

        # Check for tables, figures, formulas within <sec/p> tags and remove them
        n = xml_tree.findall(".//sec/p/table-wrap")
        if len(n) > 0:
            for node in n:
                node.getparent().remove(node)

        n = xml_tree.findall(".//sec/p/fig")
        if len(n) > 0:
            for node in n:
                node.getparent().remove(node)

        # n = xml_tree.findall(".//disp-formula")
        # if len(n) > 0:
        #     for node in n:
        #         node.getparent().remove(node)

        n = xml_tree.findall(".//back")
        if len(n) > 0:
            for node in n:
                node.getparent().remove(node)

        # DROP any sections with supplementary materials
        n = xml_tree.findall(".//body//sec[@sec-type='supplementary-material']")
        if len(n) > 0:
            for node in n:
                node.getparent().remove(node)

        # Add brackets to numbered references with superscript tags
        bib = xml_tree.findall(".//sup//xref[@ref-type='bibr']")
        if len(bib) > 0:
            for node in bib:
                node.text = f" [{node.text}]"

        # Add ^ and _ to /sup and /sub tags
        sup = xml_tree.findall(".//sup")
        if len(sup) > 0:
            for node in sup:
                node.text = f"^{node.text}"

        subs = xml_tree.findall(".//sub")
        if len(subs) > 0:
            for node in subs:
                node.text = f"_{node.text}"

        xml_tree = cls._replace_mathml_with_latex(xml_tree)

        return xml_tree

    @classmethod
    def get_sections(cls, xml_tree):
        "Get the all sections from the XML data (etree) and return it as a list of dictionaries"

        sections = []
        # Get the abstract text and add it to the sections
        abstract = xml_tree.findall(".//abstract//p")
        text = ""
        for part in abstract:
            abstract_p = ["".join(p.itertext()) for p in part.iter("p")]
            text += "\n" + " ".join(abstract_p)
        text = re.sub(r"\n {3,}", " ", text.strip()).replace("^None", "")
        text = re.sub(r"\n\t+", " ", text)
        if text.strip() != "":
            sections.append(
                {
                    "text": text,
                    "section_title": "Abstract",
                    "section_type": "ABSTRACT"
                }
            )

        # get all the sections from the XML and format them as
        # (section_type, section_title, [paragraphs])
        paragraphs = xml_tree.xpath("//body//sec/p")
        section_paragraphs = []
        if len(paragraphs) > 0:
            for paragraph in paragraphs:
                try:
                    paragraph_text = cls._stringify_children(paragraph).strip()
                    paragraph_text = re.sub(r"\n {3,}", " ", paragraph_text).replace(
                        "^None", ""
                    )
                    paragraph_text = re.sub(r"\n\t+", " ", paragraph_text)

                    paragraph_title = paragraph.find("../title")
                    if paragraph_title is not None:
                        paragraph_title = cls._stringify_children(paragraph_title).strip()
                    else:
                        paragraph_title = ""

                    section_type = paragraph.getparent().attrib.get("sec-type", None)
                    if section_type is None:
                        section_type = (
                            paragraph.getparent()
                            .getparent()
                            .attrib.get("sec-type", None)
                        )
                    if section_type is None:
                        section_type = ""

                    par_dict = {
                        "section_type": section_type.strip(),
                        "paragraph_title": paragraph_title.strip(),
                        "paragraph_text": paragraph_text,
                    }
                    section_paragraphs.append(par_dict)
                except Exception:
                    continue

        # Get the body text and add it to the sections
        # if a paragraph is not in a section, it has no title, then add it to the introduction
        body_text = []
        paragraph_id = 0

        intro = xml_tree.xpath("//body/p")
        if len(intro) > 0:
            for paragraph in intro:
                paragraph_text = cls._stringify_children(paragraph).strip()
                if len(paragraph_text) > 0:
                    body_text.append(
                        {
                            "text": paragraph_text,
                            "section_title": "Introduction",
                            "section_type": "INTRO",
                            "paragraph_id": paragraph_id,
                        }
                    )
                    paragraph_id += 1

        # if a paragraph is in a section, it has a title, then add it to the corresponding section
        for sec in section_paragraphs:
            if (
                (
                    sec["section_type"].lower()
                    not in ["discussion", "discussions", "conclusion", "conclusions"]
                )
                and (
                    not any(
                        word in sec["paragraph_title"].lower()
                        for word in ["discussion", "conclusion"]
                    )
                )
                and (len(sec["paragraph_text"]) > 0)
            ):
                body_text.append(
                    {
                        "text": sec["paragraph_text"],
                        "section_title": sec["paragraph_title"],
                        "section_type": sec["section_type"],
                        "paragraph_id": paragraph_id,
                    }
                )
                paragraph_id += 1

        # return None if the full article is not available
        if body_text:
            sections.extend(body_text)

        # Get the conclusion text and add it to the sections
        conclusion = {}
        text = ""
        title = ""
        count = 0
        for sec in section_paragraphs:
            # if section_type is  "conclusion"
            if (sec["section_type"] in ["conclusion", "conclusions"]) and count == 0:
                text = sec["paragraph_text"]
                title = sec["paragraph_title"]
                count += 1
            elif (sec["section_type"] in ["conclusion", "conclusions"]) and count > 0:
                text += "\n" + sec["paragraph_text"]
        # if section_type is not "conclusion"  but section_title is "conclusion"
        if text.strip() == "":
            for sec in section_paragraphs:
                if any(
                    word in sec["paragraph_title"].lower()
                    for word in ["conclusion", "conclusions"]
                ):
                    text += "\n" + sec["paragraph_text"]
                    title = sec["paragraph_title"]
        # if section_type is not "conclusion" and section_title is not "conclusion" return None
        if text.strip() != "":
            sections.append({
                "text": text.strip(),
                "section_title": title.strip(),
                "section_type": "CONCLUSION",
            })

        # Get the discussion text and add it to the sections
        discussion = {}
        text = ""
        title = ""
        count = 0
        for sec in section_paragraphs:
            # if section_type is  "discussion"
            if (sec["section_type"] in ["discussion", "discussions"]) and count == 0:
                text = sec["paragraph_text"]
                title = sec["paragraph_title"]
                count += 1
            elif (sec["section_type"] in ["discussion", "discussions"]) and count > 0:
                text += "\n" + sec["paragraph_text"]
        # if section_type is not "discussion"  but section_title is "discussion"
        if text.strip() == "":
            for sec in section_paragraphs:
                if any(
                    word in sec["paragraph_title"].lower()
                    for word in ["discussion", "discussions"]
                ):
                    text += "\n" + sec["paragraph_text"]
                    title = sec["paragraph_title"]
        # if section_type is not "discussion" and section_title is not "discussion" return None
        if text.strip() != "":
            sections.append({
                "text": text.strip(),
                "section_title": title.strip(),
                "section_type": "DISCUSSION"
            })

        return sections

    @classmethod
    def _get_date_from_date_elem(cls, date_elem):
        date_type = date_elem.attrib.get("pub-type") or date_elem.attrib.get("date-type")

        year = date_elem.find("year")
        year_text = ""
        if year is None:
            return date_type, None
        year_text = year.text

        month = date_elem.find("month")
        season = date_elem.find("season")
        month_text = "1"
        if month is not None:
            month_text = month.text
        elif season is not None:
            month_text = season.text.replace("–", "-").split("-")[-1]

        day = date_elem.find("day")
        day_text = "1"
        if day is not None:
            day_text = day.text
        date_str = f"{year_text} {month_text} {day_text}".replace("00", "01").strip()
        date_str = date_str.replace("00", "01") # set default to 01 if any value is 00
        date_str = " ".join(date_str.split()[:3]) # remove any extra parts keep only (year, month, day)
        if not date_str:
            return date_type, None
        try:
            parsed_date = parser().parse(
                date_str,
                default=datetime.date(1, 1, 1),
                fuzzy=True,
            )
        except Exception as ex:
            if "day is out of range for month" in str(ex):
                d = parser().parse(f"{year_text} {month_text}".strip(), fuzzy=True)
                max_day_of_month = calendar.monthrange(d.year, d.month)[1]
                parsed_date = datetime.datetime(d.year, d.month, max_day_of_month)
            else:
                raise
        return date_type, parsed_date.strftime("%Y-%m-%d")

    @classmethod
    def get_publication_dates(cls, xml_tree):
        front = xml_tree.find(".//front")
        if front is None:
            front = xml_tree

        dates = front.findall(".//pub-date")
        accepted_date = front.find(".//history/date[@date-type='accepted']")
        if accepted_date is not None:
            dates.append(accepted_date)
        publication_dates = {}
        if dates is not None:
            for date in dates:
                date_type, parsed_date = cls._get_date_from_date_elem(date)
                if parsed_date and date_type:
                    date_type = date_type.replace("-", "_")
                    publication_dates[f"{date_type}_date"] = parsed_date
        return publication_dates

    @classmethod
    def get_article_ids(cls, xml_tree, source_type: str, filename: str):
        """
        Get the article_id based on source_type and all alternative article_ids
        """
        source_type_id_type_map = {
            "pmc": "pmc",
            "medrxiv": "doi",
            "biorxiv": "doi",
            "mdpi": "doi",
        }
        front = xml_tree.find(".//front")
        front_available = True
        if front is None:
            front = xml_tree
            front_available = False
        
        pub_id_type = source_type_id_type_map[source_type]
        article_ids = []
        main_article_id = None
        article_id_elems = front.findall(".//article-id") if front_available else xml_tree.findall(".//id")
        id_type_attrib_name = "pub-id-type" if front_available else "type"
        for article_id in article_id_elems:
            article_ids.append(
                {
                    "idtype": article_id.attrib.get(id_type_attrib_name, ""),
                    "value": article_id.text,
                }
            )
            if article_id.attrib.get(id_type_attrib_name, "") == pub_id_type:
                main_article_id = article_id.text.strip().replace("/", "-")
        if main_article_id is None:
            main_article_id = filename.split(".")[0].upper() # get the article_id from the filename
        return main_article_id, article_ids

    @classmethod
    def get_journal_info(cls, xml_tree):
        journal_info = {}

        journal_meta = xml_tree.find(".//front/journal-meta")

        # get journal name
        if journal_meta is not None:
            journal_name = journal_meta.find(".//journal-title")
            if journal_name is not None:
                journal_info["fulljournalname"] = journal_name.text or ""

            # get the journal issn
            issn = journal_meta.findall(".//issn")
            journal_info["issn"] = issn[0].text or "" if len(issn) > 0 else None
            journal_info["alternative_issn"] = issn[1].text or "" if len(issn) > 1 else None

        # get the article volume
        volume = xml_tree.find(".//volume")
        if volume is not None:
            journal_info["volume"] = volume.text or ""
        else:
            journal_info["volume"] = ""

        # get the article pages
        fpages = xml_tree.find(".//fpage")
        if fpages is not None:
            fpages_text = fpages.text or ""
        else:
            fpages_text = ""

        lpages = xml_tree.find(".//lpage")
        if lpages is not None:
            lpages_text = lpages.text or ""
        else:
            lpages_text = ""
        journal_info["pages"] = f"{fpages_text}-{lpages_text}".strip("-")

        return journal_info

    @classmethod
    def get_article_info(cls, xml_tree, source_type: str, filename: str):
        """Get the article info from the XML tree and return it as a dictionary"""
        article_info = {}

        front = xml_tree.find(".//front")
        front_available = True
        if front is None:
            front_available = False
            front = xml_tree

        # get article title
        title = front.find(".//article-title") if front_available else front.find(".//title")
        if title is not None:
            article_info["title"] = title.text or ""

        # add keywords
        article_info["keywords"] = [
            p.text.strip() for p in front.findall(".//kwd") if p.text is not None
        ] if front_available else [
            p.text.strip() for p in front.findall(".//keywords/keyword") if p.text is not None
        ]

        # get article_types
        article_type = xml_tree.getroot().attrib.get('article-type')
        if article_type is not None:
            article_info["article_types"] = [article_type]
        else:
            article_info["article_types"] = []

        # get publication_date
        publication_dates = cls.get_publication_dates(xml_tree)
        article_info["date"] = (
            publication_dates.get("pub_date")
            or publication_dates.get("ppub_date")
            or publication_dates.get("epub_date")
            or publication_dates.get("pmc_release_date")
            or publication_dates.get("accepted_date")
        )
        article_info["date"] = article_info["date"] or "0001-01-01"

        # get year
        article_info["year"] = "{:04d}".format(int(re.match(r"\b(\d{4})\b", article_info["date"])[1]))

        # get article id
        article_info["article_id"], article_info["alternative_article_ids"] = (
            cls.get_article_ids(xml_tree, source_type, filename)
        )

        # get the authors
        article_info["authors"] = cls.get_authors(xml_tree)

        # get journal_info
        article_info["journal_info"] = cls.get_journal_info(xml_tree)

        return article_info

    @classmethod
    def get_authors(cls, xml_tree):
        """Get the authors from the XML tree
        Args:
            xml_tree (Element): The lxml node pointing to a medline document
        Returns:
            list: A list of dictionaries containing the author name
        """
        authors = []
        authors_elems = []
        front_available = False
        if xml_tree.find(".//front") is not None:
            front_available = True
            authors_elems = xml_tree.find(".//front").findall('.//contrib[@contrib-type="author"]')
        else:
            authors_elems = xml_tree.find(".//authors").findall(".//author")
        
        first_name_path = "name/given-names" if front_available else "givenname"
        last_name_path = "name/surname" if front_available else "familyname"
        initials_path = "name/prefix" if front_available else "prefix"
        suffix_path = "name/suffix" if front_available else "suffix"

        for contrib in authors_elems:
            author = {
                "first": (
                    contrib.find(first_name_path).text
                    if contrib.find(first_name_path) is not None
                    else ""
                ),
                "last": (
                    contrib.find(last_name_path).text
                    if contrib.find(last_name_path) is not None
                    else ""
                ),
                "initials": (
                    contrib.find(initials_path).text
                    if contrib.find(initials_path) is not None
                    else ""
                ),
                "suffix": (
                    contrib.find(suffix_path).text
                    if contrib.find(suffix_path) is not None
                    else ""
                )
            }
            full_name = f"{author['initials']} {author['first']} {author['last']} {author['suffix']}"
            full_name = re.sub(r" {2,}", " ", full_name).strip() # remove any extra spaces
            authors.append({"name": full_name})
        return authors

    @classmethod
    def get_url_of_article(cls, article_id, source_type):
        source_type_url_map = {
            "pmc": f"https://pmc.ncbi.nlm.nih.gov/articles/{article_id}/",
            "medrxiv": f"https://www.medrxiv.org/content/{article_id.replace('-', '/')}",
            "biorxiv": f"https://www.biorxiv.org/content/{article_id.replace('-', '/')}",
            "mdpi": f"https://doi.org/{article_id.replace('-', '/')}",
        }
        url = source_type_url_map[source_type]
        return url

    @classmethod
    def get_metadata(cls, xml_tree, source_type, filename):
        """Get some metadata from the XML tree and return it as a dictionary"""

        metadata = {}

        # get article ids
        main_article_id, _ = cls.get_article_ids(xml_tree, source_type, filename)
        metadata["url"] = cls.get_url_of_article(main_article_id, source_type)

        # get the publication dates
        publication_dates = cls.get_publication_dates(xml_tree)
        metadata.update(publication_dates)

        return metadata

    @classmethod
    def create_full_text_from_sections(cls, sections):
        full_text = ""
        for i, section in enumerate(sections):
            if i == 0 or section["section_title"] != sections[i - 1]["section_title"]:
                full_text += "\n\n" + section["section_title"] + "\n\n"
                full_text += section["text"]
            else:
                full_text += "\n\n" + section["text"]
        full_text = full_text.strip()
        return full_text if full_text else None
    
    @classmethod
    def parse(cls, xml_string: str, file_path: str):
        try:
            xml_tree = etree.parse(BytesIO(bytes(xml_string, encoding="utf-8")))
        except etree.XMLSyntaxError:
            xml_tree = etree.parse(
                BytesIO(bytes(xml_string, encoding="utf-8")), parser=etree.HTMLParser()
            )

        filename = file_path.split("/")[-1]
        if "pubmed" in file_path:
            if filename.startswith("pmc"):
                source_type = "pmc"
            else:
                source_type = "pmid"
        elif "medrxiv" in file_path:
            source_type = "medrxiv"
        elif "biorxiv" in file_path:
            source_type = "biorxiv"
        elif "mdpi" in file_path:
            source_type = "mdpi"

        # clean the xml with unnecessary tags
        xml_tree = cls.clean_xml(xml_tree)

        # get article info
        article_info = cls.get_article_info(xml_tree, source_type, filename)

        # get the meta info of the article
        meta = cls.get_metadata(xml_tree, source_type, filename)

        # get the abstract, body_text, conclusion and discussion sections
        sections = cls.get_sections(xml_tree)
        abstract_text = next((sec["text"] for sec in sections if sec["section_type"] == "ABSTRACT"), None)
        if source_type == "pmid":
            full_text = None
        else:
            full_text = cls.create_full_text_from_sections(sections)

        return {
            **article_info,
            "text": abstract_text,
            "full_text": full_text,
            "meta": meta
        }


class PMIDXMLParser(XMLArticleParser):
    def __init__(self, inputCol="file_content", outputCol="json"):
        super(PMIDXMLParser, self).__init__(inputCol, outputCol)

    @classmethod
    def get_abstract(cls, xml_tree):
        """Get the abstract text from the XML tree of the article
        Args:
            xml_tree (Element): The lxml node pointing to a medline document
        Returns:
            dict: A dictionary containing the abstract text, section title and section type
        """

        article = xml_tree.find(".//MedlineCitation/Article")
        category = "Label"
        if article.find("Abstract/AbstractText") is not None:
            # parsing structured abstract
            if len(article.findall("Abstract/AbstractText")) > 1:
                abstract_list = list()
                for abstract in article.findall("Abstract/AbstractText"):
                    section = abstract.attrib.get(category, "")
                    if section != "UNASSIGNED":
                        abstract_list.append("\n")
                        abstract_list.append(abstract.attrib.get(category, "") + ":")

                    section_text = cls._stringify_children(abstract)
                    abstract_list.append(section_text)
                abstract = "\n".join(abstract_list)
            else:
                abstract = (
                    cls._stringify_children(article.find("Abstract/AbstractText"))
                    or ""
                )
        elif article.find("Abstract") is not None:
            abstract = cls._stringify_children(article.find("Abstract")) or ""
        else:
            abstract = ""

        if abstract.strip() == "":
            return None
        else:
            return {
                "text": abstract,
                "section_title": "Abstract",
                "section_type": "ABSTRACT",
            }

    @classmethod
    def get_sections(cls, xml_tree):
        abstract = cls.get_abstract(xml_tree)
        if abstract is not None:
            return [abstract]
        else:
            return []

    @classmethod
    def get_article_ids(cls, xml_tree):
        """Get the article IDs from the XML tree
        Args:
            xml_tree (Element): The lxml node pointing to a medline document
        Returns:
            list: A list of dictionaries containing the article IDs and their id types
        """

        article_ids = []
        article_id_list = xml_tree.findall(".//PubmedData/ArticleIdList/ArticleId")
        if article_id_list is not None:
            for article_id in article_id_list:
                article_ids.append(
                    {
                        "idtype": article_id.attrib.get("IdType", ""),
                        "value": article_id.text,
                    }
                )
        return article_ids

    @classmethod
    def get_publication_date(cls, xml_tree):
        """Get the publication date of the article from the XML tree
        Args:
            xml_tree (Element): The lxml node pointing to a medline document
        Returns:
            str : publication date in "%Y-%m-%d" format
        """
        date = xml_tree.find(".//PubmedData/History/PubMedPubDate[@PubStatus='pubmed']")
        if date is not None:
            year = date.find("Year")
            if year is None:
                return None
            year = year.text

            month = date.find("Month")
            month = month.text if month is not None else "01"
            month = "0" + month if len(month) == 1 else month

            day = date.find("Day")
            day = day.text if day is not None else "01"
            day = "0" + day if len(day) == 1 else day

            return f"{year}-{month}-{day}"
        return None

    @classmethod
    def get_journal_info(cls, xml_tree):
        """Get the journal info from the XML tree
        Args:
            xml_tree (Element): The lxml node pointing to a medline document
        Returns:
            dict: A dictionary containing the journal name and issn
        """
        journal_info = {}
        article = xml_tree.find(".//MedlineCitation/Article")

        if article is not None:
            # Get the journal full name
            title = article.find("Journal/Title")
            if title is not None:
                journal_info["fulljournalname"] = title.text or ""

            # Get the journal ISSN
            issn = article.find("Journal/ISSN")
            if issn is not None:
                journal_info["issn"] = issn.text or ""

            # Get the article volume
            volume = article.find("Journal/JournalIssue/Volume")
            journal_info["volume"] = ""
            if volume is not None:
                journal_info["volume"] = volume.text or ""

            # Get the article pages
            pages = article.find("Pagination/MedlinePgn")
            journal_info["pages"] = ""
            if pages is not None:
                journal_info["pages"] = pages.text or ""

        return journal_info

    @classmethod
    def parse_mesh_terms_with_subs(cls, xml_tree):
        """
        Parse the mesh terms with subheadings from the XML tree
        Args:
            xml_tree (Element): The lxml node pointing to a medline document
        Returns:
            list : List of mesh terms with descriptor and qualifiers
        """

        mesh_heading_list = xml_tree.find(".//MedlineCitation/MeshHeadingList")
        mesh_terms = []
        if mesh_heading_list is not None:
            for mesh_heading in mesh_heading_list.getchildren():
                descriptor_name_elem = mesh_heading.find("DescriptorName")
                mesh_terms.append(
                    {
                        "descriptor_name": descriptor_name_elem.text,
                        "descriptor_id": descriptor_name_elem.attrib.get("UI"),
                        "is_major_topic": descriptor_name_elem.attrib.get("MajorTopicYN") == "Y",
                        "qualifiers": [
                            {
                                "qualifier_name": qualifier.text,
                                "qualifier_id": qualifier.attrib.get("UI"),
                                "is_major_topic": qualifier.attrib.get("MajorTopicYN") == "Y",
                            }
                            for qualifier in mesh_heading.findall("QualifierName")
                        ],
                    }
                )
        return mesh_terms

    @classmethod
    def get_substances(cls, xml_tree):
        substances = []
        substances_list = xml_tree.findall(".//ChemicalList/Chemical")
        if substances_list is not None:
            for substance in substances_list:
                reg_num = substance.find("RegistryNumber").text
                name = substance.find("NameOfSubstance").text
                ui = substance.find("NameOfSubstance").attrib["UI"]
                substances.append({
                    "reg_num": reg_num,
                    "substance_name": name,
                    "ui": ui
                })
        return substances

    @classmethod
    def get_references(cls, xml_tree):
        references = []
        references_list = xml_tree.findall(".//ReferenceList/Reference")
        if references_list is not None:
            for reference in references_list:
                article_ids = []
                article_id_list = reference.findall(".//ArticleIdList/ArticleId")
                if article_id_list is not None:
                    for article_id in article_id_list:
                        article_ids.append(
                            {
                                "idtype": article_id.attrib.get("IdType", ""),
                                "value": article_id.text,
                            }
                        )
                references.append({
                    "citation": reference.find("Citation").text,
                    "article_ids": article_ids
                })
        return references

    @classmethod
    def get_species(cls, mesh_terms: list) -> Union[List[Literal["Humans", "Animals"]], None]:
        """
        Get the species under study from the mesh_terms.
        Args:
            mesh_terms list(str) : List of mesh_terms of the article
        Returns:
            list (str) | None : ["Humans"] or ["Humans", "Animals"] or None if no species was found
        """

        species = []
        if "D006801:Humans" in mesh_terms:
            species.append("Humans")
        if "D000818:Animals":
            species.append("Animals")
        return species if species else None

    @classmethod
    def get_authors(cls, xml_tree):
        """Get the authors from the XML tree
        Args:
            xml_tree (Element): The lxml node pointing to a medline document
        Returns:
            list: A list of dictionaries containing the name and affiliation
        """

        authors = []
        author_list = xml_tree.findall(".//AuthorList/Author")
        if author_list is not None:
            for author_elm in author_list:
                first = (
                    author_elm.find("ForeName").text
                    if author_elm.find("ForeName") is not None
                    else ""
                )
                last = (
                    author_elm.find("LastName").text
                    if author_elm.find("LastName") is not None
                    else ""
                )
                initials = (
                    author_elm.find("Initials").text
                    if author_elm.find("Initials") is not None
                    else ""
                )
                suffix = (
                    author_elm.find("Suffix").text
                    if author_elm.find("Suffix") is not None
                    else ""
                )
                affiliation = (
                    cls._stringify_children(
                        author_elm.find("AffiliationInfo/Affiliation")
                    )
                    if author_elm.find("AffiliationInfo/Affiliation") is not None
                    else ""
                )
                full_name = f"{initials} {first} {last} {suffix}"
                full_name = re.sub(
                    r" {2,}", " ", full_name
                ).strip()  # remove any extra spaces
                authors.append({"name": full_name, "affiliations": [affiliation]})
        return authors

    @classmethod
    def get_article_info(cls, xml_tree, source_type: str, filename: str):
        """Get the article info from the XML tree
        Args:
            xml_tree (Element): The lxml node pointing to a medline document
        Returns:
            dict: A dictionary containing the article title, language and publication type
        """

        article = xml_tree.find(".//MedlineCitation/Article")
        article_info = {}

        # Get the article title
        article_info["title"] = ""
        if article.find("ArticleTitle") is not None:
            article_info["title"] = (
                cls._stringify_children(article.find("ArticleTitle")) or ""
            )

        # Get article keywords
        keywords = []
        keyword_list = xml_tree.findall(".//KeywordList/Keyword")
        if keyword_list is not None:
            for keyword in keyword_list:
                keywords.append(keyword.text or "")
        article_info["keywords"] = keywords

        # Get the article language
        article_info["languages"] = ""
        if article.find("Language") is not None:
            article_info["languages"] = [language.text for language in article.findall("Language")]

        # Get the article publication type
        type_infos = article.findall("PublicationTypeList/PublicationType")
        article_info["article_types"] = ""
        if len(type_infos) > 0:
            article_info["article_types"] = [type_info.text for type_info in type_infos]

        # Get species
        mesh_terms = cls.parse_mesh_terms_with_subs(xml_tree)
        article_info["mesh_terms"] = mesh_terms
        article_info["substances"] = cls.get_substances(xml_tree)
        article_info["references"] = cls.get_references(xml_tree)
        article_info["species"] = cls.get_species(mesh_terms)

        # Get publication date
        article_info["date"] = cls.get_publication_date(xml_tree)
        if not article_info["date"]:
            raise Exception("Required field date not available for this article.")

        # get year
        article_info["year"] = int(re.match(r"\b(\d{4})\b", article_info["date"])[1])

        # get article id
        article_info["article_id"] = xml_tree.find(
            ".//PubmedData/ArticleIdList/ArticleId[@IdType='pubmed']"
        ).text
        article_info["alternative_article_ids"] = cls.get_article_ids(xml_tree)

        # get authors
        article_info["authors"] = cls.get_authors(xml_tree)

        # get journal_info
        article_info["journal_info"] = cls.get_journal_info(xml_tree)

        return article_info

    @classmethod
    def get_metadata(cls, xml_tree, source_type, filename):
        """Get article metadata from the XML tree and return it as a dictionary"""

        pmid = xml_tree.find(
            ".//PubmedData/ArticleIdList/ArticleId[@IdType='pubmed']"
        ).text
        article_url = f"https://pubmed.ncbi.nlm.nih.gov/{pmid}"

        metadata = {
          "pub_date": cls.get_publication_date(xml_tree),
          "url": article_url
      }
        return metadata


class ArticleSectionsSplitter:

    def __init__(
        self,
        chunk_size=2000,
        min_chunk_size=400,
        chunk_overlap=150,
        seperator_list=["\n\n", "\n", ". ", " "],
    ):
        self.chunk_size = chunk_size
        self.min_chunk_size = min_chunk_size
        self.chunk_overlap = chunk_overlap
        self.seperator_list = seperator_list

    def _replace_latex_with_placeholder(self, text:str):
        """
        Identify and replace the LaTex string in text with equal length placeholder
        """
        latex_pattern = r"(\$.*?\$|\\\(.*?\\\)|\\\[.*?\\\])"
        latex_matches = [(match.start(), match.group()) for match in re.finditer(latex_pattern, text)]

        # Replace LaTeX strings with equal-length placeholders
        modified_text = text
        for i, (start, latex) in enumerate(latex_matches):
            placeholder = f"__LATEX_{i}__".ljust(len(latex), "_")
            modified_text = modified_text[:start] + placeholder + modified_text[start + len(latex):]
        return modified_text, latex_matches
    
    def _restore_replaced_latex(self, splits, latex_matches):
        if latex_matches:
            restored_splits = []
            for split in splits:
                for i, (_, latex) in enumerate(latex_matches):
                    placeholder = f"__LATEX_{i}__".ljust(len(latex), "_")
                    split = split.replace(placeholder, latex)
                restored_splits.append(split)
            return restored_splits
        return splits

    def split_text(self, text):
        if not text or type(text) != str:
            return []
        
        if len(text) <= self.chunk_size:
            return [text]
        
        replaced_text, latex_matches = self._replace_latex_with_placeholder(text)

        # Split the modified text
        text_splitter = RecursiveCharacterTextSplitter(
            chunk_size=self.chunk_size,
            chunk_overlap=self.chunk_overlap,
            separators=self.seperator_list,
            keep_separator="end",
        )

        splits = text_splitter.split_text(replaced_text)

        if not any(len(split) < self.min_chunk_size for split in splits):
            return self._restore_replaced_latex(splits, latex_matches)

        # handle short splits
        updated_splits = []
        end_index_of_prev_split = 0
        for idx, split in enumerate(splits):
            if len(updated_splits) == 0:
                updated_splits.append(split)
                continue
            end_index_of_prev_split = max(0, end_index_of_prev_split - self.chunk_overlap) # adjust for overlap
            end_index_of_prev_split = replaced_text.index(splits[idx - 1], end_index_of_prev_split) + len(splits[idx - 1])
            
            is_split_short = len(split) < self.min_chunk_size
            is_prev_split_short = len(updated_splits[-1]) < self.min_chunk_size

            if is_split_short or is_prev_split_short:
                for i in range(
                    len(updated_splits[-1]) - self.chunk_overlap,
                    len(updated_splits[-1]),
                ):
                    overlapped_text = updated_splits[-1][i:]
                    if split.startswith(overlapped_text):
                        break
                else:
                    overlapped_text = ""

                if len(overlapped_text) > 0:
                    merged_text = updated_splits[-1] + split[len(overlapped_text):]
                else:
                    # to find the whitespace chars between two splits that may have been lost during first splitting
                    start_index_of_current_split = replaced_text.index(split, end_index_of_prev_split)
                    seperator = replaced_text[
                        end_index_of_prev_split:start_index_of_current_split
                    ]
                    merged_text = updated_splits[-1] + seperator + split
                if len(merged_text) <= self.chunk_size:
                    updated_splits[-1] = merged_text
                else:
                    re_splits = []
                    separators = self.seperator_list
                    while len(re_splits) != 2:
                        re_splits = RecursiveCharacterTextSplitter(
                            chunk_size=len(merged_text) - self.min_chunk_size,
                            chunk_overlap=self.chunk_overlap,
                            separators=separators,
                            keep_separator="end",
                        ).split_text(merged_text)
                        if not separators:
                            break
                        separators = separators[1:]
                    updated_splits = updated_splits[:-1] + re_splits
            else:
                updated_splits.append(split)

        return self._restore_replaced_latex(updated_splits, latex_matches)

    def split_sections(self, sections, filter_sections=None):
        # convert section to dictionaries if it is of type Row
        if isinstance(sections, list) and all(isinstance(item, Row) for item in sections):
            sections = [item.asDict() for item in sections]
        filtered_sections = (
            filter(lambda sec: sec["section_type"] in filter_sections, sections)
            if filter_sections
            else sections
        )
        updated_sections = self.merge_short_sections(filtered_sections)
        splits = []
        for section in updated_sections:
            # skip section if it has less then 150 chars
            if len(section["text"]) < 150:
                continue
            split_texts = self.split_text(section["text"])
            # add section meta to splits
            for split_text in split_texts:
                split = {
                    "text": split_text,
                    "section_title": section["section_title"],
                    "section_type": section["section_type"],
                }
                splits.append(split)

        return splits

    def merge_short_sections(self, sections: list):
        """Merge same section if they are less then min_split_length to prevent short splits"""

        # group same section
        section_groups = []
        current_group = []

        # deepcopy sections to not mutate the original sections
        sections_copy = deepcopy(sections)
        for i, section in enumerate(sections_copy):
            if i == 0 or section["section_title"] == sections_copy[i - 1]["section_title"]:
                current_group.append(section)
            else:
                section_groups.append(current_group)
                current_group = [section]
        if current_group:
            section_groups.append(current_group)

        # merge sections of same section if shorter than min_chunk_size
        updated_sections = []
        for section_group in section_groups:
            if len(section_group) == 1:
                updated_sections.extend(section_group)
                continue
            
            for idx, current_section in enumerate(section_group):
                if idx == 0:
                    updated_sections.append(current_section)
                    continue
                previous_section = updated_sections[-1]

                if (
                    len(current_section["text"]) < self.min_chunk_size
                    or len(previous_section["text"]) < self.min_chunk_size
                ):
                    merged_text = previous_section["text"] + "\n\n" + current_section["text"]
                    previous_section["text"] = merged_text
                else:
                    updated_sections.append(current_section)

        return updated_sections
