#!/bin/bash

# Configuration de l'environnement pour ETL-openfoodfact

# Java 17 pour PySpark
export JAVA_HOME="/Users/carnegie/Library/Java/JavaVirtualMachines/ms-17.0.16/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"

# Python virtual environment
export VENV_PATH="/Users/carnegie/Documents/ETL-openfoodfact/ETL-openfoodfact/.venv"
export PATH="$VENV_PATH/bin:$PATH"

# PySpark configuration
export PYSPARK_PYTHON="$VENV_PATH/bin/python"
export PYSPARK_DRIVER_PYTHON="$VENV_PATH/bin/python"

echo "✅ Environnement configuré :"
echo "   - JAVA_HOME: $JAVA_HOME"
echo "   - Python: $(which python)"
echo "   - Java: $(java -version 2>&1 | head -1)"
