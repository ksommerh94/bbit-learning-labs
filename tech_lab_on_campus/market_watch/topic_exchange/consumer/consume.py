#!/usr/bin/env python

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
import sys

from consumer_sol import MQConsumer  # pylint: disable=import-error


def main() -> None:
    if len(sys.argv) < 3:
        print("Usage: python3 consume.py <sector> <queue_name>")
        print("Example: python3 consume.py tech tech_queue")
        sys.exit(1)
    
    sector = sys.argv[1]
    queue_name = sys.argv[2]
    
    consumer = MQConsumer(sector=sector, queue_name=queue_name)
    consumer.start_consuming()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Interrupted")
        try:
            sys.exit(0)
        except SystemExit:
            os._exit(0)
