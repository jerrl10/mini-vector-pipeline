import xml.etree.ElementTree as ET
from datetime import datetime
from pathlib import Path

import requests
from airflow.decorators import dag, task
from docling.document_converter import DocumentConverter

ARXIV_CATEGORY = "cs.CL"
DATA_DIR = Path("/opt/airflow/data/arxiv_papers")


@dag(
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["arxiv", "docling"],
)
def fetch_arxiv_papers():
    @task
    def fetch_metadata():
        """Fetch metadata and PDF links from ArXiv"""
        url = f"http://export.arxiv.org/api/query?search_query=cat:{ARXIV_CATEGORY}&start=0&max_results=3"
        response = requests.get(url)
        response.raise_for_status()

        root = ET.fromstring(response.text)
        ns = {"atom": "http://www.w3.org/2005/Atom"}
        results = []
        for entry in root.findall("atom:entry", ns):
            title = entry.find("atom:title", ns).text.strip()
            pdf_url = (
                entry.find("atom:id", ns).text.strip().replace("abs", "pdf") + ".pdf"
            )
            results.append({"title": title, "pdf_url": pdf_url})
        return results

    @task
    def download_pdfs(papers):
        """Download PDF files"""
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        saved_files = []
        for paper in papers:
            pdf_path = DATA_DIR / f"{paper['title'].replace(' ', '_')}.pdf"
            r = requests.get(paper["pdf_url"], timeout=30)
            if r.status_code == 200:
                pdf_path.write_bytes(r.content)
                saved_files.append(str(pdf_path))
        return saved_files

    @task
    def extract_texts(pdf_paths: list[str]):
        """Extract text content from PDFs using Docling"""
        converter = DocumentConverter()
        results = []
        for path in pdf_paths:
            doc = converter.convert(path)
            text = doc.document.export_to_markdown()
            results.append({"path": path, "text": text[:500] + "..."})  # preview only
        return results

    papers = fetch_metadata()
    pdfs = download_pdfs(papers)
    extract_texts(pdfs)


pipeline = fetch_arxiv_papers()
