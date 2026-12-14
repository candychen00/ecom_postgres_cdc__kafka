
import requests


def get_data(url, params=None, headers=None, timeout=120):
    try:
        response = requests.get(url, params=params, headers=headers, timeout=timeout)
        response.raise_for_status()  # Raises an exception on 4xx / 5xx
        return response.json()
    except requests.exceptions.Timeout:
        print("Api request timeout.")
    except requests.exceptions.HTTPError as e:
        print(f"HTTP error: {e}")
    except requests.exceptions.RequestException as e:
        print(f"Api request failed:{e}")
    return None

