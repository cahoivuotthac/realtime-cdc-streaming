"""Creates a turnstile data producer"""
import logging 
from pathlib import Path 

from confluent_kafka import avro 

from models.producer import Producer, Station
from models.turnstile_hardware import TurnstileHardware

logger = logging.getLogger(__name__)

class Turnstile(Producer):
	# Class attribute 
	key_schema = f"{Path(__file__).parents[0]}/schemas/turnstile_key.json"
	value_schema = f"{Path(__file__).parents[0]}/schemas/turnstile_value.json"	

	def __init__(self, station: Station):
		super().__init__(
			topic_name="turnstile",
			key_schema=Turnstile.key_schema,
			value_schema=Turnstile.value_schema,
			num_partitions=1,
			num_replicas=1
		)
	
		# Aggregation -> if Turnstile object is deleted, Station object isn't deleted 
		self.station = station

		# Compostion -> if Turnstile object is deleted, TurnstileHardware object also is deleted
		self.turnstile_hardware = TurnstileHardware(station) 
	
	def run(self, timestamp, time_step):
		"""Simulates riders entering through the turnstile"""

		num_entries = self.turnstile_hardware.get_entries(timestamp, time_step)

		# each person entering turnstile is an event 
		for i in range(num_entries):
			value = {
				'station_id': self.station.station_id,
				'station_name': self.station.name,
				'line': self.station.color
			}

			logger.info(f"Publish turnstile: person: {i} | station_id: {self.station.station_id}"
                        f"station_name: {self.station.name} | line: {self.station.color}")
			
			self.producer.product(
				topic='turnstile',
				key={'timestamp': self.time_millis()},
				value=value,
				key_schema=self.key_schema,
				value_schema=self.value_schema
			)
