import hashlib          # ליצירת hash ייחודי לקובץ
import json             # להמרת dict ל-JSON
import logging          # לניהול לוגים
import os               # לקריאת משתני סביבה וגודל קובץ
from pathlib import Path                # לעבודה עם נתיבי קבצים
from confluent_kafka import Producer    # לפרסום הודעות ל-Kafka
import requests                         # לשליחת HTTP POST ל-MongoDB Loader
from PIL import Image                   # לפתיחת קבצי תמונה
import pytesseract                      # ל-OCR וחילוץ טקסט מתמונה


def setup_logger():
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))  # מגדיר רמת לוג מתוך משתנה סביבה
    return logging.getLogger("ingestion-service")              # מחזיר logger עם שם השירות


class IngestionConfig:
    def __init__(self):
        self.IMAGE_DIRECTORY = os.getenv("IMAGE_DIRECTORY", "/app/data")                    # נתיב תיקיית התמונות
        self.MONGO_LOADER_URL = os.getenv("MONGO_LOADER_URL", "mongodb://mongodb:27017/")   # כתובת MongoDB Loader
        self.KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")  # כתובת Kafka

    def validate(self):
        if not all([self.IMAGE_DIRECTORY, self.MONGO_LOADER_URL, self.KAFKA_BOOTSTRAP_SERVERS]):  # בודק שכל הערכים קיימים
            raise ValueError("Missing required config values")


class OCREngine:
    def __init__(self, logger):
        self.logger = logger

    def extract_text(self, image_path):
        self.logger.info(f"Extracting text from {image_path}")              # מדווח על תחילת חילוץ
        return pytesseract.image_to_string(Image.open(image_path))          # פותח תמונה ומחזיר את הטקסט שבה


class MetadataExtractor:
    def __init__(self, logger):
        self.logger = logger

    def extract_metadata(self, image_path):
        self.logger.info(f"Extracting metadata from {image_path}")   # מדווח על תחילת חילוץ מטא-דאטה
        with Image.open(image_path) as img:                          # פותח את התמונה
            return {
                "file_size_bytes": os.path.getsize(image_path),      # גודל הקובץ בבייטים
                "width": img.width,                                  # רוחב בפיקסלים
                "height": img.height,                                # גובה בפיקסלים
                "file_format": img.format,                           # פורמט הקובץ (JPEG, PNG וכו')
            }

    def generate_image_id(self, image_path):
        return hashlib.md5(Path(image_path).read_bytes()).hexdigest()  # מחשב hash על תוכן הקובץ ומחזיר כ-string


class MongoLoaderClient:
    def __init__(self, mongo_loader_url, logger):
        self.logger = logger
        self.mongo_loader_url = mongo_loader_url

    def send(self, file_path, image_id):
        self.logger.info(f"Sending {file_path} to MongoDB Loader")    # מדווח על שליחה
        with open(file_path, "rb") as f:                              # פותח את הקובץ כ-bytes
            response = requests.post(
                self.mongo_loader_url,                                # כתובת ה-Loader
                files={"file": f},                                    # שולח את הקובץ הבינארי
                data={"image_id": image_id},                          # שולח את המזהה
            )
        return response.status_code == 200                            # מחזיר True אם הצליח


class KafkaPublisher:
    def __init__(self, bootstrap_servers, topic_name, logger):
        self.logger = logger
        self.topic_name = topic_name
        self.producer = Producer({"bootstrap.servers": bootstrap_servers})      # מאתחל את ה-Kafka producer

    def publish(self, event):
        self.logger.info(f"Publishing event to topic {self.topic_name}")        # מדווח על פרסום
        self.producer.produce(
            topic=self.topic_name,                                              # שם ה-topic
            value=json.dumps(event).encode("utf-8"),                            # ממיר את האירוע ל-bytes
        )
        self.producer.flush()                                                   # מוודא שההודעה נשלחה


class IngestionOrchestrator:
    def __init__(self, config, ocr_engine, metadata_extractor, mongo_client, publisher, logger):
        self.config = config
        self.ocr_engine = ocr_engine
        self.metadata_extractor = metadata_extractor
        self.mongo_client = mongo_client
        self.publisher = publisher
        self.logger = logger

    def process_image(self, image_path):
        self.logger.info(f"Processing image: {image_path}")                         # מדווח על תחילת עיבוד
        image_id = self.metadata_extractor.generate_image_id(image_path)            # יוצר מזהה ייחודי
        event = {
            "image_id": image_id,                                                   # מזהה התמונה
            "text": self.ocr_engine.extract_text(image_path),                       # טקסט גולמי
            "metadata": self.metadata_extractor.extract_metadata(image_path),       # מטא-דאטה
        }
        self.mongo_client.send(image_path, image_id)                                # שולח קובץ בינארי ל-MongoDB
        self.publisher.publish(event)                                               # מפרסם אירוע RAW ל-Kafka
        self.logger.info(f"Done processing image: {image_id}")                      # מדווח על סיום

    def run(self):
        self.logger.info("Starting ingestion")                                          # מדווח על תחילת ריצה
        self.config.validate()                                                          # מוודא שהקונפיג תקין
        for image_path in Path(self.config.IMAGE_DIRECTORY).iterdir():                  # עובר על כל קובץ בתיקייה
            self.process_image(image_path)                                              # מעבד כל תמונה
        self.logger.info("Ingestion complete")                                          # מדווח על סיום


def main():
    logger = setup_logger()                                         # יוצר logger

    config = IngestionConfig()                                      # טוען קונפיגורציה
    ocr_engine = OCREngine(logger)                                  # מאתחל OCR
    metadata_extractor = MetadataExtractor(logger)                  # מאתחל חילוץ מטא-דאטה
    mongo_client = MongoLoaderClient(config.MONGO_LOADER_URL, logger)                          # מאתחל חיבור ל-MongoDB Loader
    publisher = KafkaPublisher(config.KAFKA_BOOTSTRAP_SERVERS, "raw", logger)       # מאתחל Kafka publisher

    orchestrator = IngestionOrchestrator(                           # מרכיב את כל הרכיבים יחד
        config=config,
        ocr_engine=ocr_engine,
        metadata_extractor=metadata_extractor,
        mongo_client=mongo_client,
        publisher=publisher,
        logger=logger,
    )

    orchestrator.run()                                              # מפעיל את ה-pipeline


if __name__ == "__main__":
    main()                                                          # נקודת הכניסה לתוכנית