import logging
from pathlib import Path

from confluent_kafka import avro

from models import Turnstile
from models.producer import Producer
from pprint import pprint

logger = logging.getLogger(__name__)

class Station(Producer):
	"""Defines a single station"""

	# parents[0]: nearest parent dir
	key_schema = avro.load(f"{Path(__file__).parents[0]}/schemas/arrival_key.json")
	value_schema = avro.load(f"{Path(__file__).parents[0]}/schemas/arrival_value.json")

	def __init__(self, station_id, name, color, direction_a=None, direction_b=None):
		self.name = name # station name 

		# transform station name: 
			# 1. lower case
			# 2. / -> _and_ 
			# 3. " ", "-" to "_"
			#  4. erasae '

			# Ridgeland (63rd-bound)	ridgeland_(63rd_bound)
			# North/Clybourn (95th-bound)   north_and_clybourn_(95th_bound) 	
		station_name = (
			self.name.lower()
				.replace("/", "_and_")
				.replace(" ", "_")
				.replace("-", "_")
				.replace("'", "")
		)

		topic_name = f"org.chicago.cta.station.arrivals.{station_name}" 

		super().init(
			topic_name,
			key_schema=Station.key_schema,
			value_schema=Station.value_schema,
			num_partitions=2, #  Events from one station are stored in 1 topic, and that topic is split into 2 partitions
			num_replicas=1 
		)

		self.station_id = int(station_id)
		self.color = color
		self.dir_a = direction_a
		self.dir_b = direction_b
		self.a_train = None
		self.b_train = None
		self.turnstile = Turnstile(self)