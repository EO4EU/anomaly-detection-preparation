import logging
import os
import json
from src.configs import config
from src.machine_learning import my_ml
from src.comms.kafka_consumer import KafkaConsumer
from src.comms.kafka_producer import KafkaProducer
from src.comms.configurations import CONFIG_KAFKA_CONSUMER
from src.comms.configurations import CONFIG_KAFKA_PRODUCER
import json
import pandas as pd
import zlib

from src.s3_storage.s3 import s3_driver
from pathlib import Path

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

target = config.PROMETHEUS_URL
producer = KafkaProducer(config.WRITING_KAFKA, CONFIG_KAFKA_PRODUCER)
producer_last = None
scaler = None
pca = None
preprocessing_type = int(os.getenv('PREPROCESSING'))
pca_components = int(os.getenv('PCA'))

def get_data(df:pd.DataFrame):
    """
    Turn into string the last row of the given dataset.
    Used to send via Kafka the latest metrics for evaluation
    """
    row = df.tail(1)
    row_dict = row.to_dict(orient='records')[0]
    row_str = json.dumps(row_dict)
    return row_str

def create_msg(namespace:str, name:str, mode:int, data:str='', s3_location:str=''):
    """
    Create the message that will be sent to Kafka
    """
    msg = {
        'source': config.SOURCE,
        'namespace': namespace,
        'name': name,
        'mode': mode,
        'data': data,
        's3_location': s3_location
    }
    msg_str = json.dumps(msg).encode('utf-8')
    return zlib.compress(msg_str)

def msg_processing(msg:bytes):
    try:
        msg_dict = json.loads(zlib.decompress(msg).decode('utf-8'))
        logger.info(f'{len(msg)} bytes')
        logger.info(msg_dict)
    except Exception as e:
        logger.error(e)
        return

    global scaler, pca

    if msg_dict['mode'] == 1:    # data from S3 bucket
        try:
            s3_location = msg_dict['s3_location']
            dir = str(Path(s3_location).parent)
            s3_driver.download(Path(s3_location), Path(s3_location))  # download dataset from s3
            logger.info(f'Downloaded dataset from s3 bucket: {s3_location}')

            data, scaler, columns = my_ml.scaler_fit(s3_location, type=preprocessing_type, is_file=True)
            df = pd.DataFrame(data, columns=columns)           # losing time column, don't forget
            dataset = f'{dir}/dataset.csv'
            df.to_csv(dataset, index=False)

            if pca_components !=0:
                data, pca = my_ml.pca_fit(dataset, pca_components, is_file=True)
                columns = [f'C{str(i+1)}' for i in range(0, pca_components)]
                df = pd.DataFrame(data, columns=columns)           
                df.to_csv(dataset, index=False)

            s3_location = dataset
            s3_driver.upload(Path(dataset), Path(s3_location))  # upload to s3 bucket
            logger.info(f'Uploaded dataset to s3 bucket: {s3_location}')
            namespace, name = msg_dict['namespace'], msg_dict['name']
            msg = create_msg(namespace=namespace, name=name, mode=1, s3_location=s3_location)
            producer.send_message(config.SOURCE, msg)
        except Exception as e:
            logger.error(e)
            return

    elif msg_dict['mode'] == 2:  # data from Kafka message
        namespace, name, data = msg_dict['namespace'], msg_dict['name'], msg_dict['data']
        data_dict = json.loads(data)
        df = pd.DataFrame([data_dict])
        if 'Time' in df.columns:
            df.drop('Time', inplace=True, axis=1)
        columns = df.columns
        try:
            data = my_ml.scaler_transform(df.to_numpy(), scaler, is_file=False)
            if pca is not None:
                data = my_ml.pca_transform(data, pca, is_file=False)
                columns = [f'C{str(i+1)}' for i in range(0, pca_components)]
            df = pd.DataFrame(data, columns=columns)     
            data_str = get_data(df)
            msg = create_msg(namespace=namespace, name=name, mode=2, data=data_str)
            producer.send_message(config.SOURCE, msg)
            if config.LAST:
                producer_last.send_message(config.SOURCE, msg)
        except Exception as e:
            logger.error(e)
            return

def run():
    current_directory = os.getcwd()
    logger.info(f"The current working directory is: {current_directory}")
    logger.info(config.SOURCE)
    logger.info(f'Prometheus URL: {config.PROMETHEUS_URL}')

    global producer_last
    if config.LAST:
        producer_last = KafkaProducer(config.WRITING_LAST_KAFKA, CONFIG_KAFKA_PRODUCER)

    consumer = KafkaConsumer(
        [config.READING_KAFKA],
        CONFIG_KAFKA_CONSUMER,
        msg_processing,
    )
    consumer.consume()

if __name__ == "__main__":
    run()

