# superset_config.py
import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "my-secret-key-12345")

# Enable public access for testing
PUBLIC_ROLE_LIKE = "Gamma"
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
}

# SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset.db"