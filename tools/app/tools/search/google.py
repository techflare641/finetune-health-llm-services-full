from logs import logger
from settings import settings
from tools.base import BaseTool
from tools.manager import add_tools

from .providers import *


@add_tools(
    name="WebSearch",
    description="A wrapper around web search tool. Useful for when you need to deidentify or mask sensitive information in patient notes, or remove PHI entities from the text",
    shot="deidentify the following text: sample text",
)
class GoogleSearchTool(BaseTool):
    _provider = None

    @property
    def provider(self):
        if not self._provider:
            if settings.serper_api_key:
                self._provider = SERPER(settings.serper_api_key)
            else:
                raise AttributeError("No provider found. please set websearch api key.")
        return self._provider

    def annotate(self, input, configs):
        logger.debug(f"search for {input}")
        results = self.provider.search(input, limit=configs.get("top_k"))
        return results

    def parse(self, site, type="site"):
        snippet = None
        link = None
        if type == "answerBox":
            snippet = site.get("answer", site.get("snippet"))
            link = site.get("link")
        elif type == "knowledgeGraph":
            snippet = site.get("description", site.get("type"))
            link = site.get("descriptionLink")
        else:
            link = site["link"]
            snippet = site.get("snippet")
        attributes = site.get("attributes")
        if attributes:
            snippet += "\n"
            snippet += "\n".join(f"{k}: {v}" for k, v in attributes.items())
        return {
            "title": site["title"],
            "source": link,
            "snippet": snippet,
            "attributes": attributes,
            "type": type,
            "content": None,
        }

    def get_result(self, df, configs):
        sites = df.get("organic")
        should_scrape = configs.get("scrape") == "True"
        answer = df.get("answerBox")
        knowledege = df.get("knowledgeGraph")
        nodes = []
        if answer:
            nodes.append(self.parse(answer, type="answerBox"))
        if knowledege:
            nodes.append(self.parse(knowledege, type="knowledgeGraph"))
        for site in sites:
            nodes.append(self.parse(site=site, type="site"))
        if should_scrape:
            scrapped_links = [node["source"] for node in nodes if node.get("source")]
            contents = self._provider.scrape_batch(scrapped_links)
        else:
            contents = {}
        results = []
        for node in nodes:
            node["content"] = contents.get(node["source"])
            if node["content"] or node["snippet"]:
                results.append(node)
        return results

    def get_meta(self, df, configs):
        return {
            "knowledge_graph": df.get("knowledgeGraph"),
            "search_parameters": df.get("searchParameters"),
        }

    def stop(self, force=False):
        self._provider.stop()
        return super().stop(force)
