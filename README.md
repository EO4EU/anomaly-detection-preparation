![The EO4EU logo](./docs/eo4eu-logo.png)

Funded by the EU.

# anomaly-detection-preparation

This component subcribes to a Kafka topic awaiting for messages from the previous component of the anomaly detection workflow. Once it receives a message, it checks whether the data are located in a S3 bucket (training dataset) or are encaspulated in the message itself (current data instances for anomaly detection). Next, the data are retrieved and go through standardization and/or PCA to reduce the dimensionality. The type of standardization and the number of principal components are set using environmental variables. If the message includes the training dataset, the resulting version that went through standardization and/or PCA is uploaded to S3. Otherwise, the resulting data are sent to the next component of the anomaly detection workflow directly through the Kafka message. It should be noted that this component sends the S3 location of the uploaded dataset to the ``training`` component only. Data for anomaly detection are sent to both the ``training`` and ``detection`` components respectively.