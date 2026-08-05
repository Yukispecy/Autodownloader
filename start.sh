#!/bin/bash
pip install --upgrade pip wheel setuptools
pip install tgcrypto==1.2.5 --only-binary=:all: || pip install tgcrypto==1.2.5
pip install -r requirements.txt
python bot.py
