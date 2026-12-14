from .csv_summary import summarize_csv
from .text_report import report_text

OPERATIONS = {
    "text_report": {"extension": ".txt", "description": "Text file statistics", "process": report_text},
    "csv_summary": {"extension": ".csv", "description": "CSV column summary", "process": summarize_csv},
}
