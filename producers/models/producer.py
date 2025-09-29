"""Producer base-class providing common utilites and functionality"""
import time
import logging

# Kafka confluent
from confluent_kafka import avro
from confluent_kafka.avro import AvroProducer
from confluent_kafka.admin import AdminClient, NewTopic

# Project modules
from settings import BROKER_URL, SCHEMA_REGISTRY_URL

# Module configurations
logger = logging.getLogger(__name__)

class Producer: 
	"""Defines and provides common functionality amogst Producers"""
	
	# Tracks existing topics across all Producer instances 
	existing_topics = set([]) 

	def __init__(
		self,
		topic_name,
		key_schema,
		value_schema=None,
		num_partitions=1, 
		num_replicas=1		
	):
		"""Initializes a Producer object with basic settings"""
		self.topic_name = topic_name
		self.key_schema = key_schema
		self.value_schema = value_schema
		self.num_partitions = num_partitions
		self.num_replicas = num_replicas 

		self.broker_properties = {
			"bootstrap.servers": BROKER_URL
		}

		# Configure AvroProducer 
		schema_registry = avro.CachedSchemaRegistryClient(SCHEMA_REGISTRY_URL)
		self.producer = AvroProducer(self.broker_properties, schema_registry=schema_registry)
		
		# Kafka Admin
		# AdminClient helps developers interact with Kafka cluster using Python code 
		# instead of cli command 
		self.admin = AdminClient(self.broker_properties)

		# If the topic does not already exist, try to create it
		if self.topic_name not in Producer.existing_topics:
			self.create_topic()
			Producer.existing_topics.add(self.topic_name) 

	def topic_exists(self) -> bool:
		return self.admin.list_topics.topics.get(self.topic_name)
	 
	def create_topic(self) -> None:
		"""Creates the producer topic if it does not already exist"""
		if self.topic_exists():
			logger.info(f"Topic {self.topic_name} already existed")
			return 
		
		# Asynchronous task 
		self.admin.create_topics([
			NewTopic(
				topic = self.topic_name,
				num_partitions = self.num_partitions,
				replication_factor = self.num_replicas
			)
		])

		# Each future object is equivalent to each required topic creation 
		for topic, future in future.items():
			try: 
				future.result()
				logger.info(f"Created topic {topic}")
			except Exception as e: 
				logger.error(f"Error when creating topic {topic}: {e}")
				raise

	def close(self):
		"""Prepares the producer for exit by cleaning up the producer"""
		# Write cleanup code for the Producer here
		# flush() call gives a convenient way to ensure all previously sent messages have actually completed.
		self.producer.flush()

	def time_millis(self):
		"""Use this function to get the key for Kafka Events"""
		return int(round(time.time() * 1000))