import json
import sys
import time

from cta_poller import get_all_trains


POLL_INTERVAL = 30


def main():
    """poll CTA n write normalized JSON"""
    while True:
        try:
            trains = get_all_trains()

            for train in trains:
                # 1 JSON obj / line so each line is a Kafka msg
                print(json.dumps(train), flush=True)

        except Exception as error:
            # errs go to stderr
            print(
                f"CTA polling error: {error}",
                file=sys.stderr,
                flush=True,
            )

        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()