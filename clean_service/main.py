class CleanConfig:
    def __init__(self):
        # טוען תצורת Kafka
        pass

class KafkaConsumer:
    def __init__(self, bootstrap_servers, topic_name, group_id, logger):
        self.logger = logger

    def start(self, callback):
        # מאזין ומעביר הודעות לעיבוד [cite: 203]
        pass

class TextCleaner:
    def __init__(self, logger):
        self.logger = logger

    def clean(self, text):
        # מחזיר טקסט מנוקה [cite: 206]
        pass

class CleanOrchestrator:
    def __init__(self, consumer, cleaner, publisher, logger):
        self.consumer = consumer
        self.cleaner = cleaner
        self.publisher = publisher
        self.logger = logger

    def handle_event(self, event):
        # מנקה ומפרסם
        pass

    def run(self):
        # מפעיל לולאת צריכה
        pass