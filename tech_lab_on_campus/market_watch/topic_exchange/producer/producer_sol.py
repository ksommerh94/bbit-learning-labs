
# Copyright 2024 Bloomberg Finance L.P.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pika  # pylint: disable=import-error
from producer_interface import mqProducerInterface


class mqProducer(
    mqProducerInterface
):  # pylint: disable=too-many-instance-attributes
    """Defines an interface for a Producer."""

    def __init__(
        self, ticker: str, price: str, sector: str, exchange_name: str = "Stock Exchange", pub_delay: float = 1
    ) -> None:
        self.ticker = ticker
        self.price = price
        self.sector = sector
        # Create routing key dynamically: stock.{ticker}.{sector}
        self.routing_key = f"stock.{ticker}.{sector}"
        self.message = f"{ticker} is ${price}"
        self.exchange = exchange_name
        self.pub_delay = pub_delay
        self.run = threading.Event()
        self.pool = ThreadPoolExecutor(max_workers=1)
        self.setup_rmq_connection()

    def __del__(self):
        print("Closing RMQ connection on destruction")
        self.connection.close()

    def setup_rmq_connection(self):
        con_params = pika.URLParameters(os.environ["AMQP_URL"])

        # Using blocking connection isn't safe across threads. Only use this within a single thread.
        # Our current threadpool has a max of 1 worker.
        self.connection = pika.BlockingConnection(parameters=con_params)
        self.channel = self.connection.channel()

        # Create the exchange if not already present - specify it's a topic exchange
        self.channel.exchange_declare("Stock Exchange", exchange_type='topic')

    def start_publishing(self):
        if self.run.is_set():
            print("Publishing thread started. No-op")
            return

        # Turn on our threading flag & start a thread which runs our publishing loop
        self.run.set()
        self.pool.submit(self.pub_loop)

    def stop_publishing(self):
        self.run.clear()
        print("Attempting to join pub thread")
        self.pool.shutdown()

    def pub_loop(self):
        while self.run.is_set():
            data = self.message
            print(f"Submitting data message {data} with routing key {self.routing_key}")
            self.channel.basic_publish(
                self.exchange,
                self.routing_key,
                data,
                pika.BasicProperties(
                    content_type="text/plain",
                    delivery_mode=pika.DeliveryMode.Transient,
                ),
            )
            time.sleep(self.pub_delay)

    def publishOrder(self) -> None:
        """Publish a single message."""
        print(f"Submitting data message {self.message} with routing key {self.routing_key}")
        self.channel.basic_publish(
            self.exchange,
            self.routing_key,
            self.message,
            pika.BasicProperties(
                content_type="text/plain",
                delivery_mode=pika.DeliveryMode.Transient,
            ),
        )


# Código de prueba comentado - usar publish.py para ejecutar
# test_obj = mqProducer("TSLA", "150.50", "tech")
# test_obj.publishOrder()
