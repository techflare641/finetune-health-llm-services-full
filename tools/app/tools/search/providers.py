import re
import unicodedata
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import unquote, urlparse

import requests
from helpers.cache import Cache
from html2text import HTML2Text
from logs import logger


class Provider:
    _api_key = None
    _url = None
    _type = None
    _html2text = None
    _sites_cache = Cache(ttl=15 * 60)
    _robots_cache = Cache(ttl=6 * 60 * 60)
    _scrapers_executors = ThreadPoolExecutor(20)

    def __init__(self, api_key):
        self._api_key = api_key

    def get_html2text(self):
        if not self._html2text:
            h = HTML2Text()
            h.ignore_links = True
            h.ignore_images = True
            h.ignore_mailto_links = True
            self._html2text = h
        return self._html2text

    def get_hearders(self):
        return {"X-API-KEY": self._api_key, "Content-Type": "application/json"}

    def get_payload(self, query, limit=None):
        return {
            "q": query,
            "num": limit or 3,
        }

    def scrape_batch(self, urls):
        results = {}
        urls = list(set(urls))  # remove duplicates
        future_to_url = {
            self._scrapers_executors.submit(self.scrape, url): url for url in urls
        }
        for future in as_completed(future_to_url):
            url = future_to_url[future]
            try:
                data = future.result()
                results[url] = data
            except Exception as e:
                print(f"An error occurred while processing {url}: {e}")
                results[url] = None
        return results

    def search(self, query, limit):
        headers = self.get_hearders()
        payload = self.get_payload(query=query, limit=limit)
        response = requests.post(self._url, headers=headers, json=payload)
        response.raise_for_status()
        return response.json()

    def get_url_contents(self, url):
        if self.is_wikipedia_url(url):
            return self.get_wikipedia_content(url)
        try:
            response = requests.get(url, allow_redirects=True, timeout=5)
            if response.status_code != 200:
                return None
        except:
            return None
        html = response.text
        return self.cleanup_html(html)

    def is_wikipedia_url(self, url):
        try:
            parsed_url = urlparse(url)
            is_wikipedia_domain = parsed_url.netloc.endswith("wikipedia.org")
            is_wikipedia_path = parsed_url.path.startswith("/wiki/")
            return is_wikipedia_domain and is_wikipedia_path
        except Exception as e:
            return False

    def get_wikipedia_content(self, page_url):
        try:
            # Parse the URL to extract the page title
            parsed_url = urlparse(page_url)
            page_title = unquote(parsed_url.path.split("/")[-1])

            # Wikipedia API endpoint
            url = "https://en.wikipedia.org/w/api.php"
            params = {
                "action": "query",
                "prop": "extracts",
                "explaintext": True,  # To get plain text content without HTML tags
                "titles": page_title,
                "format": "json",
            }

            # Send the request
            response = requests.get(url, params=params, timeout=3)
            data = response.json()

            # Extract and return the content
            page = next(iter(data["query"]["pages"].values()))
            if "extract" in page:
                return page["extract"]
        except:
            logger.error(f"Failed to get wikipedia content: {page_url}")
        return None

    def can_scrape(self, url):
        parsed_url = urlparse(url)
        base_url = f"{parsed_url.scheme}://{parsed_url.netloc}"
        robots_txt_url = f"{base_url}/robots.txt"
        cache_value = self._robots_cache.get(robots_txt_url)
        if cache_value:
            logger.info(f"Use cache content for {robots_txt_url}")
            return cache_value
        allow_scrape = True
        try:
            # Make a request to fetch robots.txt
            response = requests.get(robots_txt_url, timeout=3)
            if response.status_code == 200:
                # Check if the robots.txt contains 'Disallow' for the given path
                user_agent = "*"
                path = parsed_url.path

                # Parse robots.txt
                lines = response.text.split("\n")
                applicable_lines = []
                for line in lines:
                    if line.startswith("User-agent:"):
                        if user_agent in line or "*" in line:
                            applicable_lines.append(line)
                        else:
                            applicable_lines = []
                    if line.startswith("Disallow:") and applicable_lines:
                        applicable_lines.append(line)

                for line in applicable_lines:
                    if line.startswith("Disallow:"):
                        disallowed_path = line.split(":")[1].strip()
                        if path.startswith(disallowed_path):
                            allow_scrape = False
            else:
                allow_scrape = True  # Default true
        except requests.exceptions.Timeout:
            pass
        except Exception:
            logger.exception(f"Failed to check can scrape: {url}")
        self._robots_cache.put(robots_txt_url, allow_scrape)
        return allow_scrape

    def scrape(self, url):
        cache_value = self._sites_cache.get(url)
        if cache_value:
            logger.info(f"Use cache content for {url}")
            return cache_value
        if self.can_scrape(url):
            content = self.get_url_contents(url)
            self._sites_cache.put(url, content)
            return content
        return None

    def cleanup_html(self, html):
        html2text = self.get_html2text()
        cleantext = re.sub(r"<(script|style)\b[^>]*>[\s\S]*?</\1\s*>", "", html)
        cleantext = html2text.handle(cleantext)
        cleantext = re.sub(r"\n\s+", "\n", cleantext).strip()
        cleantext = re.sub(r"\s+", " ", cleantext).strip()
        cleantext = (
            unicodedata.normalize("NFKD", cleantext)
            .encode("ASCII", "ignore")
            .decode("utf-8", "ignore")
        )
        cleantext = re.sub(r"[^\x20-\x7E]", "", cleantext)
        return cleantext

    def stop(self):
        try:
            self._scrapers_executors.shutdown()
        except Exception as e:
            logger.error("Failed to shutdown scraper executors :", str(e))


class SERPER(Provider):
    _url = "https://google.serper.dev/search"
    _type = "SERPER"

    def get_url_contents(self, url):
        res = super().get_url_contents(url)
        if not res:
            payload = {"url": url}
            try:
                result = requests.post(
                    url, headers=self.get_hearders(), json=payload, timeout=3
                )
                if result.status_code == 200:
                    html = result.json().get("text")
                    res = self.cleanup_html(html)
            except Exception as e:
                logger.error(f"Failed to scrape using serper {url} :", str(e))
        return res
