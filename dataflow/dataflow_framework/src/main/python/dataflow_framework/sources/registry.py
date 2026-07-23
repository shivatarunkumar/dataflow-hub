# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy of
# the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations under
# the License.
"""Registry mapping source.type -> SourceConnector. Adding a new source is:
write a new module with a @register_source class, import it below --
nothing else in the framework changes.
"""

from dataflow_framework.sources.base import SourceConnector

SOURCE_REGISTRY: dict[str, type[SourceConnector]] = {}


def register_source(name: str):

  def decorator(cls: type[SourceConnector]) -> type[SourceConnector]:
    SOURCE_REGISTRY[name] = cls
    return cls

  return decorator


def get_connector(name: str) -> SourceConnector:
  return SOURCE_REGISTRY[name]()


# Importing for registration side effects only.
from dataflow_framework.sources import bigquery  # noqa: E402,F401
from dataflow_framework.sources import gcs  # noqa: E402,F401
