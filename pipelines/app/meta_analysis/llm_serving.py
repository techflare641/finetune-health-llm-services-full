import json

import requests
from helpers.logs import logger
from helpers.settings import settings

LLM_SERVING_ENDPOINT = "meta_analysis_tool_v2"


class LLMServing:
    _llm_info = None

    @property
    def llm_info(self):
        if not self._llm_info:
            self._llm_info = self.pick_best_llm()
        return self._llm_info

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

    def _call_llm_extraction(self, document, data_points, filters=None):
        doc = document["_source"]
        journal_info = doc.get("journal_info", {})

        authors_affiliation = []
        for auth in doc.get("authors", []):
            affiliations = auth.get("affiliations")
            if isinstance(affiliations, str):
                affiliations = (
                    affiliations.replace("{}", "")
                    .replace("[", "")
                    .replace("]", "")
                    .strip()
                    .replace("\n", ",")
                    .strip(",")
                )
                authors_affiliation.append(affiliations)
            elif isinstance(affiliations, list):
                s = ", ".join(affiliations)
                authors_affiliation.append(s)
        authors_affiliation = ", ".join(authors_affiliation)


        model = self.llm_info["model_name"]
        max_tokens = self.llm_info.get("max_input_tokens", 8000)
        max_chars = max_tokens * 3

        payload = {
            "model": model,
            "title": doc["title"],
            "abstract": doc["text"] if len(doc["text"]) < max_chars else doc['text'][:max_chars],
            "affiliation": authors_affiliation,
            "journal_name": journal_info.get("fulljournalname") or "Not available",
            "data_points": data_points,
            "context_messages": [],
            "filters": {},
            "parameters": {
                "top_k": 1,
                "top_p": 0.95,
                "do_sample": True,
                "temperature": 0.01,
                "max_new_tokens": 2048,
            },
        }
        if filters:
            payload["filters"] = filters
        resp = self._call_llm_api(
            endpoint=LLM_SERVING_ENDPOINT, payload=payload, method="POST"
        )
        logger.debug(
            f"response using {model} on endpoint /{LLM_SERVING_ENDPOINT}: {resp}"
        )
        return resp.text

    def _do_extraction(self, document, data_points, filters):
        return self._call_llm_extraction(document, data_points, filters)

    def get_json_result(self, document, data_points, filters=None):
        error = None
        for retry in range(2): # call llm-serving 3 times
            try: 
                text_result = self._do_extraction(document, data_points, filters)
                json_data = json.loads(text_result)
                return json_data
            except Exception as e:
                error = e
                if retry >= 2:
                    break;
        if error:
            raise error

    def get_llms_list(self):
        response = self._call_llm_api(endpoint="list_llms_v2", method="GET")
        return response.json()["result"]

    def pick_best_llm(self):
        response = self.get_llms_list()
        tasks_priority = [
            "small_rag",
            "summarization",
            "meta_analysis",
            "default_llm",
        ]
        llm = None
        for task in tasks_priority:
            llm = next(llm for llm in response if task in llm["tasks"])
            if llm:
                break
        if not llm:
            raise AttributeError(f"No LLM found for any of {tasks_priority} tasks.")
        return llm
