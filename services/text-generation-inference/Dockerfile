FROM ghcr.io/huggingface/text-generation-inference:latest
COPY ./downloader-entrypoint.sh /downloader-entrypoint.sh
COPY ./upload_helper.py /upload_helper.py
RUN chmod +x /downloader-entrypoint.sh
ENTRYPOINT ["/downloader-entrypoint.sh"]







