import json
import re

import requests
from helpers.logs import logger
from helpers.settings import settings
from openai import AsyncOpenAI, OpenAI

class LLMUtils:
    @property
    def llm_model(self):
        return self.pick_best_llm()

    def _call_llm_api(self, endpoint, payload=None, method="POST"):
        headers = {
            "x-api-key": settings.llm_serving_api_key,
            "Content-Type": "application/json",
        }
        if settings.llm_serving_authorization:
            headers["Authorization"] = f"Basic {settings.llm_serving_authorization}"
        url = f"{settings.llm_serving_url.lstrip('/')}/{endpoint.rstrip('/')}"
        response = requests.request(method, url, headers=headers, json=payload)
        response.raise_for_status()
        return response

    def _call_llm_chat(self, prompt):
        content = f"Only write final answer.\n{prompt}"
        max_input_length = self.llm_model.get("max_input_length", 4000) * 2
        content = content[:max_input_length]
        payload = {
            "model": self.llm_model["model_name"],
            "stream": False,
            "messages": [{"role": "user", "content": content}],
            "tool_name": "no_tools_available",
            "parameters": {
                "top_k": 1,
                "top_p": 0.95,
                "do_sample": True,
                "temperature": 0.01,
                "max_new_tokens": 2048,
            },
            "guarded": False,
        }
        response = self._call_llm_api(
            endpoint="chat_with_tools_v2", payload=payload, method="POST"
        )
        return response.text

    def get_llms_list(self):
        response = self._call_llm_api(endpoint="list_llms_v2", method="GET")
        return response.json()["result"]

    def pick_best_llm(self, tasks_priority=None):
        if not tasks_priority:
            tasks_priority = ["small_rag", "summarization", "docqa"]
        response = self.get_llms_list()
        llm = None
        for task in tasks_priority:
            llms = [llm for llm in response if task in llm["tasks"]]
            if len(llms) > 0:
                llm = llms[0]
                break
        if not llm:
            raise AttributeError(f"No LLM found for any of {tasks_priority} tasks.")
        return llm


class AsyncEasyLLMUtils:
    def __init__(self):
        self._model_client = None
        self._model = None
        
    @property
    def model_client(self):
        if not self._model_client:
            if settings.temp_llm_server_url:
                model_client = AsyncOpenAI(
                    base_url=settings.temp_llm_server_url,
                    api_key=settings.temp_api_key
                )
                model = settings.temp_api_model
            else:
                bestLLM = LLMUtils().pick_best_llm()
                inference_server_url = f"http://{bestLLM['ip']}:{bestLLM['port']}/v1"
                model_client = AsyncOpenAI(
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
                bestLLM = LLMUtils().pick_best_llm()
                model = bestLLM["model_id"]
            self._model = model
        return self._model
    
    async def call_llm (self, messages, message, max_tokens=2000):
        completion = await self.model_client.chat.completions.create(
            model=self.model,
            messages=[*messages, {
                "role": "user",
                "content": message
            }],
            temperature=0.1,
            top_p=0.95,
            max_tokens=max_tokens,
        )
        return completion.choices[0].message.content
    
    async def get_file_meta(self, content):
        meta = {"summary": "", "topics": [], "title": ""}
        keys = ["summary", "topics", "title"]

        response = await self.call_llm(
            [],
            "IMPORTANT: Respond only with a valid JSON object — nothing else. No explanations, no extra text.\n"
            f"Your JSON must contain exactly these keys: summary, topics, title.\n"
            "Extract the following from the text:\n"
            f"- summary: A clear, concise summary (~150 words, shorter than the original), including personal names and key information.\n"
            f"- topics: A list of relevant topics or keywords, each up to 5 words.\n"
            f"- title: An appropriate title.\n"
            "Do not include any keys or data outside the specified ones.\n"
            "Make sure the JSON is syntactically correct and parsable.\n"
            f"Content:\n{content[:5000]}", max_tokens=500,
        )
        jsons = re.findall(r"\{[^{}]*\}", response)
        for j in jsons:
            meta.update(json.loads(j))
            
        missing_keys = [key for key in keys if key not in meta]
        if missing_keys:
            raise ValueError(f"Missing required metadata keys: {', '.join(missing_keys)}")

        return meta
        
    async def get_section_meta(self, content):
        prompt = f"""Based on the text below, write a single paragraph under 60 words.

        - Start with a keyword-optimized summary that clearly describes the main topic for search engines.
        - Then, briefly list the types of data mentioned.
        - Merge both parts into a smooth, natural paragraph.

        Text:
        {content}
        """
        response = await self.call_llm( [], prompt, max_tokens=100)
        return {"summary": response}
