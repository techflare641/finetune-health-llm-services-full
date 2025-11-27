from meta_analysis.connection_settings import Base
from sqlalchemy import JSON, Column, Float, Integer, String


class MetaAnalysisReport(Base):
    __tablename__ = "meta_analysis_report"
    id = Column(Integer, primary_key=True, index=True, autoincrement=True)
    extraction_started_at = Column(Float, nullable=False, index=True)
    authors = Column(JSON, default=[])
    source_links = Column(JSON, nullable=False)
    study_title = Column(String, nullable=False)
    journal_name = Column(String, nullable=False)
    year = Column(Integer)
    impact_factor = Column(Integer)
    h_index = Column(Integer)
    inclusions = Column(JSON)
    exclusions = Column(JSON)
    data_points = Column(JSON)
    status = Column(String, default="IN_QUEUE")
    task_id = Column(String, index=True)
    job_id = Column(String, nullable=False, index=True)
    doc_id = Column(String, nullable=False)
    kb_id = Column(String, nullable=False)
    summary = Column(String, nullable=True)


class MetaAnalysisJob(Base):
    __tablename__ = "meta_analysis_job"
    id = Column(Integer, primary_key=True, index=True, autoincrement=True)
    created_at = Column(Float, nullable=True, index=False)
    started_at = Column(Float, nullable=True, index=True)
    updated_at = Column(Float, nullable=True, index=False)
    status = Column(String, default="IN_QUEUE")
    job_id = Column(String, nullable=False, index=True)
    run_id = Column(String, nullable=False, index=True)
    data_points = Column(JSON, nullable=True) 
    filters = Column(JSON, nullable=True) 
