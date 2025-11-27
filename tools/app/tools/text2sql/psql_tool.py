from ..manager import add_tools
from ..base import BaseTool
from typing import Optional
import pandas as pd
from sqlalchemy.orm import sessionmaker
from logs import logger
from sqlalchemy import create_engine, text
from settings import settings
DATABASE_URL = f'postgresql://{settings.psql_user}:{settings.psql_password}@{settings.psql_host}:{settings.psql_port}/{settings.psql_db}'
engine = create_engine(DATABASE_URL)

from contextlib import contextmanager

@contextmanager
def get_session():
    Session = sessionmaker(bind=engine)
    session = Session()
    try:
        yield session
    except:
        session.rollback()
        raise
    finally:
        session.close()


def execute_sql(sql, n_rows: Optional[int] = 10,
                as_markdown: Optional[bool] = True,
                offset: Optional[int] = 0
                ):
    """
    Execute the provided SQL query and return the results
    :param sql: SQL query to execute
    :param n_rows: Number of records to fetch from the result. If False returns ALL the resultss
    :param as_markdown: Whether to return the results as markdown or not
    :return: all_rows, success, n_rows_total, error
        where all_rows is either a dict list /markdown containing up to n_rows_total if success == True
        and error contains exception message if success == False
    """
    if n_rows == -1 :
        n_rows = 10
    try:
        with get_session() as session:

            base_sql = sql.replace(';', '')
            sql_with_offset = f"{base_sql} LIMIT {n_rows} OFFSET {offset}"
            logger.info(f"""Executing SQL : {sql_with_offset}""")
            results = session.execute(text(sql_with_offset))
            # Count version of the query
            count_sql = f"""
                SELECT COUNT(*) as total
                FROM (
                    {base_sql}
                ) AS sub
            """
            n_rows_total = session.execute(text(count_sql)).scalar()
            if n_rows:
                all_rows = results.fetchmany(n_rows)
                all_rows = pd.DataFrame(all_rows, columns=results.keys())
                if as_markdown:
                    all_rows = all_rows.to_markdown(index=False, floatfmt=".0f")
                else:
                    all_rows = all_rows.to_dict(orient='records')

            else:
                # We want ALL the results, we return a JSON
                all_rows = results.fetchall()
                all_rows = pd.DataFrame(all_rows, columns=results.keys()).to_dict(orient='records')

            # session.close()
            return all_rows,n_rows_total,True , None
    except Exception as e:
        print("Failure in execute_sql")

        return False,False, False, str(e)


@add_tools(
    name="PSQL",
    description="Tool to execute psql code .",
    shot="",
    enabled=False,
)
class PSQL(BaseTool):
    _provider = None

    def annotate(self, input: str, configs):
        logger.info(f"PSQL input: {input}")
        logger.info(f"PSQL Config: {configs}")

        n_rows = int(configs.get('n_rows', 10))
        as_markdown = configs.get('as_markdown', True)
        offset = configs.get('offset', 0)

        as_markdown = str(as_markdown).lower()
        if as_markdown == 'true':
            as_markdown = True
        elif as_markdown == 'false':
            as_markdown = False

        all_rows, n_rows_total, success, error = execute_sql(
          sql=input,
          n_rows=n_rows,
          as_markdown=as_markdown,
          offset=offset)
        # print out all return datatyps
        # logger.info(f'Got all rows {all_rows} ')
        logger.info(f'Got n_rows_total {n_rows_total} ')
        logger.info(f'Got success  {success} ')
        logger.info(f'Got error {error} ')
        return {
            "sql_result": all_rows,
            "n_rows_total": n_rows_total,
            "success": success,
            'error_message': error,
        }


    def get_result(self, df, configs):
        return df

    def get_meta(self, df, configs):
        return {"meta": "no meta"}

    def stop(self, force=False):
        self._provider.stop()
        return super().stop(force)