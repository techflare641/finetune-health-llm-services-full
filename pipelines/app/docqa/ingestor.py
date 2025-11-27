import asyncio
import os
from concurrent.futures import ThreadPoolExecutor, as_completed

from helpers.logs import logger
from helpers.settings import settings
from ingestor.pipelines import get_pipeline

from .elastic_utils import (
    get_documents_full_text_index,
    get_full_text_docs,
    get_file_docs,
    refresh_index,
    update_doc,
)
from .llm_utils import AsyncEasyLLMUtils


class IngestorsManager:
    executor: ThreadPoolExecutor = ThreadPoolExecutor(settings.docqa_ingestors_workers)
    async_llm_utils = AsyncEasyLLMUtils()

    @property
    def supported_types(self):
        return ["pdf", "txt", "json", "doc"]

    def process(self, file_ids, paths, file_names, index_name):
        files = {}
        for file_id, p, file_name in zip(file_ids, paths, file_names):
            ext = os.path.splitext(p)[1]
            if ext not in files:
                files[ext] = []
            files[ext].append((file_id, file_name, p))
        full_text_index_name = get_documents_full_text_index(index_name)
        try:
            with ThreadPoolExecutor(
                max_workers=settings.docqa_ingestors_workers
            ) as executor:
                futures = []
                for file_type, paths in files.items():
                    pipeline = get_pipeline(file_type, index_name=index_name)
                    logger.debug(f"Get pipeline: {str(pipeline.__class__.__name__)}")
                    for (file_id, file_name, p) in paths:
                        futures.append(executor.submit(pipeline.process, [{"file_id": file_id, "path": p, "file_name": file_name}]))
                for future in as_completed(futures):
                    future.result()
        finally:
            refresh_index(index_name)
            refresh_index(full_text_index_name)
            self.extract_metadata(full_text_index_name, index_name, file_ids)

    async def generate_file_meta(self, content: str, max_retries = 2) -> dict:
        for attempt in range(max_retries):
            try:
                meta = await self.async_llm_utils.get_file_meta(content)
                return meta
            except Exception as e:
                logger.error(f"Attempt {attempt + 1} failed to generate file meta: {e}")
        return {"summary":"summary", "title":"title", "topics":[]}
    
    async def generate_section_meta(self, content: str, max_retries = 2) -> dict:
        for attempt in range(max_retries):
            try:
                meta = await self.async_llm_utils.get_section_meta(content)
                return meta
            except Exception as e:
                logger.error(f"Attempt {attempt + 1} failed to generate section meta: {e}")
        return {"summary": "summary"}
    
    def extract_metadata(self, full_text_index_name, index_name, file_ids):
        res = []
        tasks = []
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        
        docs = get_full_text_docs(index=full_text_index_name, file_ids=file_ids)
        for doc in docs:
            if "_source" in doc:
                content = doc["_source"]["text"]
                tasks.append(self.generate_file_meta(content))
                res.append({
                    "index":full_text_index_name,
                    "id":doc["_id"],
                    "meta":doc["_source"]["meta"] or {}
                })
        
        docs = get_file_docs(index_name, file_ids)
        for doc in docs:
            if "_source" in doc:
                content = doc["_source"]["text"]
                tasks.append(self.generate_section_meta(content))
                res.append({
                    "index":index_name,
                    "id":doc["_id"],
                    "meta":doc["_source"]["meta"] or {}
                })
                
        try:
            metas = loop.run_until_complete(asyncio.gather(*tasks))
            for doc, meta in zip (res, metas):
                update_doc(doc ["index"], doc["id"], {"meta": {** doc["meta"], ** meta}})
        except:
            logger.error(f"Failed extract metadata")
        finally:
            loop.close()

    async def async_process(self, file_ids, paths, file_names, index_name):
        loop = asyncio.get_event_loop()
        res = await loop.run_in_executor(
            self.executor,
            lambda: self.process(
                file_ids=file_ids,
                paths=paths,
                file_names=file_names,
                index_name=index_name,
            ),
        )
        return res


manager = IngestorsManager()
