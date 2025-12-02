import os

PROMETHEUS_URL = os.getenv('PROMETHEUS')
SOURCE = os.getenv('COMPONENT')
LAST = bool(os.getenv('LAST_STAGE'))
WRITING_LAST_KAFKA = os.getenv('KAFKA_OUTPUT_LAST')
WRITING_KAFKA = os.getenv('KAFKA_OUTPUT')
READING_KAFKA = os.getenv('KAFKA_INPUT')


