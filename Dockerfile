FROM datamechanics/spark:3.2.1-hadoop-3.3.1-java-8-scala-2.12-python-3.8-dm17
USER root

RUN curl https://packages.cloud.google.com/apt/doc/apt-key.gpg | apt-key add -
RUN curl https://packages.cloud.google.com/apt/doc/apt-key.gpg |  apt-key --keyring /usr/share/keyrings/cloud.google.gpg add -

RUN pip install --upgrade pip

RUN apt update
RUN apt-get install sudo -y

RUN sudo apt-get update
RUN sudo apt install default-jre -y
RUN sudo apt-get install openjdk-11-jre -y
RUN sudo apt-get install openjdk-11-jdk -y

RUN sudo mkdir -p /app
RUN sudo mkdir -p /app/src


COPY src/ /app/src/
COPY src/main/resources/assets/commons-pool2-2.11.1.jar /opt/spark/jars/
COPY src/main/resources/assets/hadoop-azure-3.3.4.jar /opt/spark/jars/
COPY src/main/resources/assets/kafka-clients-3.3.2.jar /opt/spark/jars/
COPY src/main/resources/assets/scala-library-2.12.17.jar /opt/spark/jars/
COPY src/main/resources/assets/spark-sql-kafka-0-10_2.12-3.4.1.jar /opt/spark/jars/
COPY src/main/resources/assets/spark-tags_2.12-3.4.1.jar /opt/spark/jars/
COPY src/main/resources/assets/spark-token-provider-kafka-0-10_2.12-3.4.1.jar /opt/spark/jars/


# Set Working Directory
WORKDIR /

COPY requirements.txt /app
COPY src/main/app/main.py /app

WORKDIR /app

RUN python3 -m pip install -r requirements.txt

CMD ["python3", "main.py"]
