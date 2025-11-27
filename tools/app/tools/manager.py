import asyncio
import time
from multiprocessing import Process, Queue
from threading import Thread
from typing import Dict
from uuid import uuid4

import sentry_sdk
from settings import settings
from logs import logger


class Event_TS(asyncio.Event):
    def set(self):
        self._loop.call_soon_threadsafe(super().set)


class ToolsManagerClass:
    def __init__(self):
        self._results_queue = Queue()
        self._tools_info = {}
        self._tools = {}
        self._workers = {}
        self._results = {}
        self._events = {}
        self._processes = {}

    def list(self):
        return [
            {
                "type": "function",
                "function": {
                    "name": name,
                    "description": info["description"],
                    "examples": [],
                },
                "endpoint": f"/tools/{name}",
                "prompt_template": "document",
                "enabled": info.get("enabled", True),
            }
            for name, info in self._tools_info.items()
        ]

    def base_tools(self):
        return [
            {
                "name": "NLP_Tools",
                "description": "A wrapper of Natural Language Processing tools. Useful for when you need to Deidentify, Obfuscate or extract / mark Named Entity Recognition (NER) on a text, you must use this tool.",
                "examples": [""],
                "endpoint": f"/tools",
                "prompt_template": "document",
            }
        ]

    def add_tool(self, name: str, cls: str, **info):
        self._tools[name] = cls
        self._tools_info[name] = info

    def start_worker(self, tool_name):
        if tool_name in self._processes and self._processes[tool_name].is_alive():
            # already running
            return
        if tool_name not in self._tools:
            # class not found
            raise ValueError(f"No tools found for {tool_name}")
        # instantiate
        worker = self._tools[tool_name](self._results_queue)
        self._workers[tool_name] = worker
        # start process
        p = Process(target=worker.run)
        self._processes[tool_name] = p
        p.start()
        logger.debug(f"Worker for {tool_name} started.")

    def results_listener(self):
        logger.debug("Check results...")
        while True:
            uuid = result = event_type = None
            event_type, uuid, result = self._results_queue.get()
            logger.debug(f"New {event_type}: {uuid}")
            if event_type == "STOP":
                break
            elif event_type == "RESULT":
                self._results[uuid] = result
                self._events[uuid].set()
            elif event_type == "ERROR":
                self._results[uuid] = result
                self._events[uuid].set()
            else:
                logger.warn(f"Unknown event type: {event_type}")
        logger.debug("Stop checking results...")

    def start_result_listener(self):
        Thread(target=self.results_listener).start()

    def start(self):
        self.start_result_listener()
        self.preload()

    def _preload(self):
        # wait for imports
        time.sleep(5)
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        for tool in settings.preload_pipelines:
            task = loop.create_task(self.async_call(tool, "test", {}))
            loop.run_until_complete(task)
        loop.close()

    def preload(self):
        Thread(target=self._preload).start()
        

    def stop(self):
        for worker in self._workers.values():
            worker.stop()
        self._results_queue.put(("STOP", None, None))
        self._workers.clear()
        self._events.clear()
        self._results.clear()
        self._processes.clear()

    def _send_task_to_worker(self, tool, task):
        self._workers[tool].put(task)

    def _call(self, uuid, tool, input, configs):
        if not configs:
            configs = {}
        self.start_worker(tool)
        self._send_task_to_worker(tool, (uuid, input, configs))

    async def async_call(self, tool: str, input: str, configs: Dict[str, str]):
        result = None
        uuid = uuid4()
        try:
            logger.debug(f"New call for {tool}: {uuid}")
            event = Event_TS()
            self._events[uuid] = event
            Thread(target=self._call, args=(uuid, tool, input, configs)).start()
            logger.debug(f"Wait for result {tool}: {uuid}")
            await event.wait()
            result = self._results[uuid]
            if isinstance(result, Exception):
                logger.exception(f"Task {uuid} on {tool} failed.", exc_info=result)
                sentry_sdk.capture_exception(result)
                raise result
        finally:
            if uuid in self._results:
                del self._results[uuid]
            if uuid in self._events:
                del self._events[uuid]
        return result


manager = ToolsManagerClass()
manager.start()


def add_tools(name: str, description: str, shot: str, enabled=True):
    def wrapper(cls, *args, **kwargs):
        manager.add_tool(
            name=name, cls=cls, description=description, shot=shot, enabled=enabled
        )
        return None

    return wrapper
