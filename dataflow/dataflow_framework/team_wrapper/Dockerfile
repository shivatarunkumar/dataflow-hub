FROM gcr.io/dataflow-templates-base/python311-template-launcher-base

ARG WORKDIR=/template
RUN mkdir -p ${WORKDIR}
COPY team_wrapper/main.py /template
COPY team_wrapper/requirements.txt /template
# Copy the dataflow_framework source and install it directly
COPY src /template/src
COPY pyproject.toml /template/pyproject.toml
WORKDIR ${WORKDIR}

ENV FLEX_TEMPLATE_PYTHON_REQUIREMENTS_FILE=requirements.txt
ENV FLEX_TEMPLATE_PYTHON_PY_FILE=main.py

# Install the local dataflow_framework package and other dependencies.
RUN pip install -U --no-cache-dir .
RUN pip install -U --no-cache-dir -r $FLEX_TEMPLATE_PYTHON_REQUIREMENTS_FILE
RUN pip download --no-cache-dir --dest /tmp/dataflow-requirements-cache -r $FLEX_TEMPLATE_PYTHON_REQUIREMENTS_FILE

ENTRYPOINT ["/opt/google/dataflow/python_template_launcher"]
