FROM python:3.13-slim
LABEL local.repo="non7top/cc-shepherd" local.purpose="test runner" local.lifecycle="disposable"
RUN pip install --no-cache-dir 'claude-chatter>=0.6.0,<0.7.0' pytest
WORKDIR /app
ENV HOME=/tmp PYTHONDONTWRITEBYTECODE=1
