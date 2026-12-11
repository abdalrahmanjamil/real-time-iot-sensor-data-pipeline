"""Superset settings for the Azure VM (metadata in the local PostgreSQL)."""
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_DATABASE_URL"]
ROW_LIMIT = 50000
