import re
import math
import time
import yaml
from openai import OpenAI
from .llm_utils import LLMUtils
from helpers.logs import logger
from helpers.settings import settings

with open("docqa/agent_docqa.yaml", "r") as file:
    prompt = yaml.safe_load (file)

# --- Prompt Templates ---

class PromptTemplate:
    def __init__ (self, prompt):
        self.prompt = prompt
        
    def get_prompt (self, **kwargs):
        res = self.prompt[:]
        for key, value in kwargs.items():
            res = res.replace(f"{{{key}}}", str(value))
        return res
    
doc_selector_prompt = PromptTemplate(prompt["DOC_SELECTOR_PROMPT"])
toc_selector_prompt = PromptTemplate(prompt["TOC_SELECTOR_PROMPT"])
sections_selector_prompt = PromptTemplate(prompt["SECTION_SELECTOR_PROMPT"])
force_selector_prompt = PromptTemplate(prompt["FORCE_SELECTOR_PROMPT"])
final_answer_prompt = PromptTemplate(prompt["FINAL_ANSWER_PROMPT"])
sections_checker_prompt = PromptTemplate(prompt["SECTIONS_CHECKER"])
# --- Manual Parser ---
def parse_id_array(text):
    match = re.search(r"\[[^\[\]]*?\]", text)
    if not match:
        raise ValueError(f"No bracketed list found in LLM output: {text}")

    content = match.group(0)[1:-1]    
    raw_items = content.split(",")

    ids = []
    for item in raw_items:
        cleaned = item.strip().strip('"').strip("'")
        if cleaned and re.match(r"^[\w\-]+$", cleaned):
            ids.append(cleaned)
        elif len(item.strip()) > 0:
            raise ValueError(f"Invalid ID item: {item}")
    return ids

# --- Main Class ---i

class DocQAAgent:
    def __init__(self, files, sections):
        def ordinal(n):
            return f"{n}{'tsnrhtdd'[(n//10%10!=1)*(n%10<4)*n%10::4]}"
        
        self._model_client = None
        self._model = None
        self.files = files
        self.sections = sections
        
        for file in self.files:
            section_count = 0
            for section in self.sections:
                if section['_source']['file_id'] == file['_source']['file_id']:
                    section_count += 1
                    
            for section in self.sections:
                if section['_source']['file_id'] == file['_source']['file_id']:
                    position = section['_source']['meta']['section_position'] + 1
                    section['_source']['meta']['section_position'] = (
                        f"{ordinal(position)} section out of {section_count} in the file"
                    )

    @property
    def model_client(self):
        if not self._model_client:
            if settings.temp_llm_server_url:
                model_client = OpenAI(
                    base_url=settings.temp_llm_server_url,
                    api_key=settings.temp_api_key
                )
                model = settings.temp_api_model
            else:
                bestLLM = LLMUtils().pick_best_llm(tasks_priority=["default_llm"])
                logger.info(f"DocQA LLM: {bestLLM['model_id']}")
                inference_server_url = f"http://{bestLLM['ip']}:{bestLLM['port']}/v1"
                model_client = OpenAI(
                    base_url=inference_server_url,
                    api_key="DUMMY_API_KEY",
                )
                model = bestLLM["model_id"]
            self._model_client = model_client
            self._model = model
        return self._model_client
    
    @property
    def model(self):
        if not self._model:
            if settings.temp_llm_server_url:
                model = settings.temp_api_model
            else:
                bestLLM = LLMUtils().pick_best_llm(tasks_priority=["default_llm"])
                model = bestLLM["model_id"]
            self._model = model
        return self._model
    
    def _call_llm (self, messages):
        completion = self.model_client.chat.completions.create(
            model=self.model,
            messages=messages,
            temperature=0.1,
            top_p=0.95,
        )                    
                    
        res = completion.choices[0].message.content
        if settings.test_mode:
            prompt = messages[-1]["content"]
            logger.debug(f"Prompt: {prompt}")
            logger.debug(f"Response: {res}")
        return res
    
    def _call_llm_stream (self, messages):
        completion = self.model_client.chat.completions.create(
            model=self.model,
            messages=messages,
            temperature=0.1,
            top_p=0.95,
            stream = True,
        )
        
        for chunk in completion:
            content = chunk.choices[0].delta.content
            if content:
                yield content
    
    def call_llm (self, messages, new_message):
        return self._call_llm ([*messages, {
            "role": "user",
            "content": new_message
        }])
        
    
    def call_llm_stream (self, messages, new_message):
        return self._call_llm_stream ([*messages, {
            "role": "user",
            "content": new_message
        }])
        
    def call_llm_prompt (self, messages, prompt, **kwargs):
        new_message = prompt.get_prompt(**kwargs);
        return self.call_llm(messages, new_message)
        
    def call_llm_prompt_stream (self, messages, prompt, **kwargs):
        new_message = prompt.get_prompt(**kwargs);
        return self.call_llm_stream(messages, new_message)

    def retrieve_documents(self):
        return [{
            'document_id': file['_source']['file_id'],
            'document_file_name': file['_source']['file_name_upload'],
            'document_title': file['_source']['meta']['title'],
            'document_topics': file['_source']['meta']['topics'],
            'document_summary': file['_source']['meta']['summary'],
        } for file in self.files]
        
    def retrieve_doc_toc_ids(self, ids):
        return [
            section['_source']['id']
            for file in self.files
            for section in self.sections
            if file['_source']['file_id'] in ids and section['_source']['file_id'] == file['_source']['file_id']
        ]
        
    
    def retrieve_tocs(self, ids):
        output = [
            {
                "section_id": section['_source']['id'],
                "section_title": section['_source']['headings'],
                "summary": section['_source']['meta']['summary'],
                "section_position_within_file": section['_source']['meta']['section_position'],
            }
            for section in self.sections
            if section['_source']['id'] in ids
        ]
        
        return output

    def retrieve_all_toc_ids(self):
        output = [
            section['_source']['id']
            for section in self.sections
        ]
        
        return output
        
    def retrieve_sections(self, ids):
        used_document_ids = {
            section['_source']['file_id']
            for section in self.sections
            if section['_source']['id'] in ids
        }

        output = [
            {
                'document_file_name': file['_source']['file_name_upload'],
                'document_title': file['_source']['meta']['title'],
                'document_topics': file['_source']['meta']['topics'],
                'document_summary': file['_source']['meta']['summary'],
                'sections': [
                    {
                        "section_id": section['_source']['id'],
                        "section_text": section['_source']['text'],
                        "section_position_within_file": section['_source']['meta']['section_position'],
                    }
                    for section in self.sections
                    if section['_source']['file_id'] == file['_source']['file_id']
                    and section['_source']['id'] in ids
                ]
            }
            for file in self.files
            if file['_source']['file_id'] in used_document_ids
        ]
        
        section_index = 1
        sorted_ids = []
        document_names = []
        for document in output:
            for section in document['sections']:
                section ["section_tag"] = f"Document {section_index}"
                section_index += 1
                sorted_ids.append(section ["section_id"])
                del section ["section_id"]
        
        return output, sorted_ids

    def safe_invoke(self, messages, prompt, inputs, retries=2, delay=0.1):
        for attempt in range(retries):
            content = ""
            try:
                content = self.call_llm_prompt(messages, prompt, ** inputs)
                ids = parse_id_array(content)
                return ids
            except Exception as e:
                logger.warning(f"[Parse Error] Attempt {attempt+1}: {e}")
                if attempt < retries - 1:
                    time.sleep(delay)
                else:
                    logger.warning(f"Failed to extract valid ID list after {retries} attempts.\nLast output: {content}")
                    return []
        return []

    def safe_invoke_bool(self, messages, prompt, inputs, retries=2, delay=0.1):
        for attempt in range(retries):
            content = ""
            try:
                content = self.call_llm_prompt(messages, prompt, ** inputs)
                if "0" in content and "1" in content:
                    if attempt < retries - 1:
                        time.sleep(delay)
                    else:
                        logger.warning(f"Failed to check the final answer after {retries} attempts.\nLast output: {content}")
                        return False
                elif "0" in content:
                    return False
                elif "1" in content:
                    return True
                else:
                    if attempt < retries - 1:
                        time.sleep(delay)
                    else:
                        logger.warning(f"Failed to check the final answer after {retries} attempts.\nLast output: {content}")
                        return False
                    
            except Exception as e:
                logger.warning(f"[Parse Error] Attempt {attempt+1}: {e}")
                if attempt < retries - 1:
                    time.sleep(delay)
                else:
                    logger.warning(f"Failed to check the final answer after {retries} attempts.\nLast output: {content}")
                    return False

    def safe_find_section (self, history, prompt, query, section_ids, top_ks, limits = 80):
        if len(section_ids) <= limits:
            tocs = self.retrieve_tocs(section_ids)
            return self.safe_invoke(history, prompt, {"query": query, "tocs": str(tocs), "top_ks": top_ks})
        
        def split_array(arr, n):
            k, m = divmod(len(arr), n)
            return [arr[i * k + min(i, m):(i + 1) * k + min(i + 1, m)] for i in range(n)]

        count = math.ceil(len(section_ids) / limits)
        splited = split_array(section_ids, count)
        selected = []
        
        for one in splited:
            tocs = self.retrieve_tocs(one)
            selected += self.safe_invoke(history, prompt, {"query": query, "tocs": str(tocs), "top_ks": top_ks})
            
        return self.safe_find_section(history, prompt, query, selected, top_ks, limits)
        
    def run(self, query, history, top_ks = 30):
        docs = self.retrieve_documents()
        toc_ids = self.retrieve_all_toc_ids()

        doc_ids = []
        section_ids = []
        
        yield {"type":"UPDATE", "content":f"{settings.product_name} is choosing right documents."}
        
        doc_ids = self.safe_invoke(history, doc_selector_prompt, {"query": query.content, "docs": str(docs)})
        
        yield {"type":"UPDATE", "content":f"{settings.product_name} is analyzing the relevant documents."}
        
        if len (doc_ids) > 0:
            doc_tocs_ids = self.retrieve_doc_toc_ids(doc_ids)
            section_ids = self.safe_find_section(history, toc_selector_prompt, query.content, doc_tocs_ids, top_ks)
        
        if len (section_ids) == 0:
            section_ids = self.safe_find_section(history, sections_selector_prompt, query.content, toc_ids, top_ks)
            
        if len (section_ids) > 0:
            section_texts, sorted_ids = self.retrieve_sections(section_ids)
            enough = self.safe_invoke_bool(history, sections_checker_prompt, {"query": query.content, "sections": section_texts})
        else:
            enough = False
            
        if not enough:
            section_ids = self.safe_find_section(history, force_selector_prompt, query.content, toc_ids, top_ks)
            section_texts, sorted_ids = self.retrieve_sections(section_ids)
        
        yield {"type":"UPDATE", "content":f"{settings.product_name} is generating the final answer."}
        
        final_answer = self.call_llm_prompt_stream(history, final_answer_prompt, query=query.content, sections=section_texts)
        
        yield {"type":"REFERENCES", "splits": sorted_ids}
        
        for chunk in final_answer:
            yield {"type":"RESPONSE", "content": chunk}