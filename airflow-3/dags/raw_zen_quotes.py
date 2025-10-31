
import os
from airflow.sdk import asset 


@asset(schedule="@daily")
def raw_zen_quotes() -> list[dict]:
    """
    Extracts a random set of quotes
    from the Zen Quotes API.
    """
    import requests

    r = requests.get("https://zenquotes.io/api/quotes/random")

    quotes = r.json()
    print(quotes)

    return quotes

@asset(schedule=[raw_zen_quotes])
def selected_quotes(context: dict) -> dict:
    """
    Transforms the extracted raw_zen_quotes 
    
    """
    import numpy as np 

    raw_zen_quotes = context["ti"].xcom_pull(
        dag_id="raw_zen_quotes",
        task_ids="raw_zen_quotes",
        key="return_value",
        include_prior_dates=True,
    ) 

    # character_counts = [quote for quote in raw_zen_quotes] 
    # quotes_character_counts = [int(nodes[i]["c"]) for i, nodes in enumerate(character_counts) ]
    
    raw_zen_quotes = raw_zen_quotes[0]
    
    print(raw_zen_quotes)
    quotes_character_counts = [int(q["c"]) for i, q in enumerate(raw_zen_quotes)]

    
    median = np.median(quotes_character_counts)

    print(f"Median character count: {median}")


    median_quotes = min(
        raw_zen_quotes, 
        key=lambda quote: abs(int(quote["c"]) - median)

    )


    print(f"Median quote index: {median_quotes}")
    raw_zen_quotes.remove(median_quotes)

    short_quote = next((quote for quote in raw_zen_quotes if int(quote["c"]) < median), None)

    long_quote = next((quote for quote in raw_zen_quotes if int(quote["c"]) > median), None)

    return {
        "median_quote": median_quotes,
        "short_quote": short_quote,
        "long_quote": long_quote,
    }


OBJECT_STORAGE_SYSTEM = os.getenv("OBJECT_STORAGE_SYSTEM", default="file")

OBJECT_STORAGE_CONN_ID = os.getenv("OBJECT_STORAGE_CONN_ID", default=None)

OBJECT_STORAGE_PATH_NEWSLETTER = os.getenv(
    "OBJECT_STORAGE_PATH_NEWSLETTER", default="/usr/local/airflow/include/newsletter/"
)

@asset(schedule=[selected_quotes])
def formatted_newsletter(context: dict) -> None:
    """
    Formats the newsletter. 
    """
    from airflow.sdk import ObjectStoragePath 

    object_storage_path = ObjectStoragePath(
        f"{OBJECT_STORAGE_SYSTEM}://{OBJECT_STORAGE_PATH_NEWSLETTER}",
        conn_id=OBJECT_STORAGE_CONN_ID,
    )

    date = context["dag_run"].run_after.strftime("%Y-%m-%d")

    selected_quotes = context["ti"].xcom_pull(
        dag_id="selected_quotes",
        task_ids=["selected_quotes"],
        key="return_value",
        include_prior_dates=True,
    ) 
    newsletter_template_path = (
        object_storage_path / "newsletter_template.txt"
    )

    newsletter_template = (
        newsletter_template_path.read_text()
    )

    selected_quotes = selected_quotes[-1]

    newsletter = newsletter_template.format(
        quote_text_1 = selected_quotes["short_quote"]["q"],
        quote_author_1 = selected_quotes["short_quote"]["a"],
        quote_text_2 = selected_quotes["median_quote"]["q"],
        quote_author_2 = selected_quotes["median_quote"]["a"],
        quote_text_3 = selected_quotes["long_quote"]["q"],
        quote_author_3 = selected_quotes["long_quote"]["a"],
        date = date,
    )

    date_newsletter_path = (
        object_storage_path / f"{date}_newsletter.txt"
    )
    date_newsletter_path.write_text(newsletter)