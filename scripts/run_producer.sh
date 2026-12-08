#!/bin/bash

set -e

if [ -z "$BROKERS" ]; then
    echo "BROKERS environment variable is not set."
    exit 1
fi

if [ -z "$CTA_API_KEY" ]; then
    echo "CTA_API_KEY environment variable is not set."
    exit 1
fi

python3 ingestion/cta_producer.py | kafka-console-producer.sh \
    --bootstrap-server "$BROKERS" \
    --producer.config ~/client.properties \
    --topic lzhang16_cta_trains