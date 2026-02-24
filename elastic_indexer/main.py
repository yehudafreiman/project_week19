class ElasticsearchClient:
    def __init__(self, es_uri, index_name, logger):
        self.logger = logger

    def upsert(self, document, image_id):
        # עדכון מסמך מאוחד באינדקס
        pass

class IndexOrchestrator:
    def __init__(self, consumer, es_client, logger):
        self.logger = logger

    def handle_event(self, event):
        # מיזוג אירועים למסמך אחד לפי image_id
        pass