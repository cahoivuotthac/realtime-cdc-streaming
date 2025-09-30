"""Creates a turnstile data producer"""
import logging 
from pathlib import Path 

from confluent_kafka import avro 

from models.producer import Produer 
from models.