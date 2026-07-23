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
"""The whole Flex Template image's job logic: one shared, generic template
parameterized entirely by --config. Most teams never fork this file --
they just point their own config at it. See
dataflow/docs/deployment-guide.md.
"""

import logging

from dataflow_framework.entrypoint import main

if __name__ == "__main__":
  logging.getLogger().setLevel(logging.INFO)
  main()
