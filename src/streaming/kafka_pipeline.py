"""
Apache Kafka Data Pipeline Simulator
Implements real-time data streaming with:
1. Producer for data generation
2. Consumer for data processing
3. S3 archival simulation
4. DynamoDB integration
"""

import json
import time
import random
import threading
from queue import Queue, Empty
from typing import Dict, List, Optional, Callable
from datetime import datetime
import os

class KafkaProducer:
    """
    Simulates Kafka Producer for real-time data generation
    """
    
    def __init__(self, topic: str = "analytics-stream"):
        """
        Initialize Kafka producer
        Args:
            topic: Kafka topic name
        """
        self.topic = topic
        self.message_queue = Queue()
        self.messages_sent = 0
        self.is_running = False
        self.producer_thread = None
        
        print(f"✓ Kafka Producer initialized for topic: {topic}")
    
    def start_producing(self, rate: int = 10):
        """
        Start producing messages at specified rate
        Args:
            rate: Messages per second
        """
        self.is_running = True
        self.producer_thread = threading.Thread(
            target=self._produce_messages,
            args=(rate,)
        )
        self.producer_thread.daemon = True
        self.producer_thread.start()
        print(f"→ Producer started: {rate} messages/second")
    
    def _produce_messages(self, rate: int):
        """
        Generate messages continuously
        """
        interval = 1.0 / rate
        
        while self.is_running:
            # Generate realistic data
            message = self._generate_message()
            
            # Add to queue (simulates sending to Kafka)
            self.message_queue.put(message)
            self.messages_sent += 1
            
            # Rate limiting
            time.sleep(interval)
    
    def _generate_message(self) -> Dict:
        """
        Generate realistic data message
        """
        message_types = ['transaction', 'user_event', 'system_metric', 'sensor_data']
        
        message = {
            'id': f"msg_{self.messages_sent}",
            'timestamp': datetime.now().isoformat(),
            'type': random.choice(message_types),
            'value': round(random.uniform(10, 1000), 2),
            'category': random.choice(['A', 'B', 'C', 'D']),
            'user_id': f"user_{random.randint(1, 100)}",
            'metadata': {
                'source': 'kafka_producer',
                'partition': random.randint(0, 3),
                'offset': self.messages_sent
            }
        }
        
        # Add type-specific fields
        if message['type'] == 'transaction':
            message['amount'] = round(random.uniform(10, 5000), 2)
            message['merchant'] = f"merchant_{random.randint(1, 50)}"
        elif message['type'] == 'sensor_data':
            message['temperature'] = round(random.uniform(15, 35), 1)
            message['humidity'] = round(random.uniform(30, 80), 1)
        
        return message
    
    def stop(self):
        """
        Stop producing messages
        """
        self.is_running = False
        if self.producer_thread:
            self.producer_thread.join(timeout=2)
        print(f"✓ Producer stopped. Total messages sent: {self.messages_sent}")


class KafkaConsumer:
    """
    Simulates Kafka Consumer for data processing
    """
    
    def __init__(self, topic: str = "analytics-stream"):
        """
        Initialize Kafka consumer
        Args:
            topic: Kafka topic to consume from
        """
        self.topic = topic
        self.messages_consumed = 0
        self.is_running = False
        self.consumer_thread = None
        self.processors = []
        
        print(f"✓ Kafka Consumer initialized for topic: {topic}")
    
    def add_processor(self, processor: Callable):
        """
        Add a message processor function
        """
        self.processors.append(processor)
    
    def start_consuming(self, producer_queue: Queue):
        """
        Start consuming messages from producer
        """
        self.is_running = True
        self.consumer_thread = threading.Thread(
            target=self._consume_messages,
            args=(producer_queue,)
        )
        self.consumer_thread.daemon = True
        self.consumer_thread.start()
        print("→ Consumer started")
    
    def _consume_messages(self, queue: Queue):
        """
        Consume and process messages
        """
        while self.is_running:
            try:
                # Get message from queue (simulates Kafka consumption)
                message = queue.get(timeout=1)
                
                # Process message
                for processor in self.processors:
                    processor(message)
                
                self.messages_consumed += 1
                
                # Simulate processing time
                time.sleep(random.uniform(0.001, 0.01))
                
            except Empty:
                continue
            except Exception as e:
                print(f"Error processing message: {e}")
    
    def stop(self):
        """
        Stop consuming messages
        """
        self.is_running = False
        if self.consumer_thread:
            self.consumer_thread.join(timeout=2)
        print(f"✓ Consumer stopped. Total messages consumed: {self.messages_consumed}")


class DataPipeline:
    """
    Main data pipeline orchestrator
    Connects Kafka, S3, and DynamoDB
    """
    
    def __init__(self, dynamodb_client=None, s3_path: str = "./data"):
        """
        Initialize data pipeline
        Args:
            dynamodb_client: DynamoDB client instance
            s3_path: Path for S3 simulation (local filesystem)
        """
        self.producer = KafkaProducer()
        self.consumer = KafkaConsumer()
        self.dynamodb_client = dynamodb_client
        self.s3_path = s3_path
        
        # Data buffers
        self.raw_data_buffer = []
        self.processed_data_buffer = []
        
        # Metrics
        self.metrics = {
            'messages_processed': 0,
            'messages_archived': 0,
            'messages_stored_db': 0,
            'pipeline_latency_ms': 0,
            'throughput_per_sec': 0
        }
        
        # Setup message processor
        self.consumer.add_processor(self._process_message)
        
        # Create S3 directories
        os.makedirs(f"{s3_path}/raw", exist_ok=True)
        os.makedirs(f"{s3_path}/processed", exist_ok=True)
        
        print("✓ Data Pipeline initialized")
    
    def _process_message(self, message: Dict):
        """
        Process individual message through pipeline
        """
        start_time = time.perf_counter()
        
        # 1. Archive raw data to S3
        self._archive_to_s3(message, 'raw')
        
        # 2. Process/Transform data
        processed = self._transform_message(message)
        
        # 3. Store processed data in DynamoDB
        if self.dynamodb_client:
            self.dynamodb_client.put_item(
                key=message['id'],
                value=processed
            )
            self.metrics['messages_stored_db'] += 1
        
        # 4. Archive processed data to S3
        self._archive_to_s3(processed, 'processed')
        
        # Update metrics
        self.metrics['messages_processed'] += 1
        latency = (time.perf_counter() - start_time) * 1000
        self._update_latency(latency)
        
        # Buffer for batch operations
        self.raw_data_buffer.append(message)
        self.processed_data_buffer.append(processed)
        
        # Flush buffers periodically
        if len(self.raw_data_buffer) >= 100:
            self._flush_buffers()
    
    def _transform_message(self, message: Dict) -> Dict:
        """
        Transform/enrich message
        """
        processed = message.copy()
        
        # Add processing metadata
        processed['processed_at'] = datetime.now().isoformat()
        processed['pipeline_version'] = '1.0'
        
        # Data enrichment
        if message.get('type') == 'transaction':
            # Calculate risk score
            amount = message.get('amount', 0)
            processed['risk_score'] = self._calculate_risk_score(amount)
            processed['fraud_check'] = processed['risk_score'] > 0.7
        
        # Anomaly detection placeholder
        processed['anomaly_detected'] = random.random() < 0.05  # 5% anomaly rate
        
        return processed
    
    def _calculate_risk_score(self, amount: float) -> float:
        """
        Simple risk scoring for transactions
        """
        if amount > 5000:
            return 0.9
        elif amount > 2000:
            return 0.6
        elif amount > 1000:
            return 0.3
        return 0.1
    
    def _archive_to_s3(self, data: Dict, folder: str):
        """
        Archive data to S3 (simulated with local filesystem)
        """
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"{self.s3_path}/{folder}/{data['id']}_{timestamp}.json"
        
        # Write to file (simulates S3 upload)
        with open(filename, 'w') as f:
            json.dump(data, f)
        
        self.metrics['messages_archived'] += 1
    
    def _flush_buffers(self):
        """
        Flush data buffers (batch operations)
        """
        if self.raw_data_buffer:
            # Batch write to S3
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            batch_file = f"{self.s3_path}/raw/batch_{timestamp}.json"
            with open(batch_file, 'w') as f:
                json.dump(self.raw_data_buffer, f)
            
            self.raw_data_buffer.clear()
        
        if self.processed_data_buffer:
            # Batch operations for processed data
            self.processed_data_buffer.clear()
    
    def _update_latency(self, latency: float):
        """
        Update average latency metric
        """
        if self.metrics['messages_processed'] == 1:
            self.metrics['pipeline_latency_ms'] = latency
        else:
            # Running average
            self.metrics['pipeline_latency_ms'] = (
                (self.metrics['pipeline_latency_ms'] * (self.metrics['messages_processed'] - 1) + latency) 
                / self.metrics['messages_processed']
            )
    
    def start(self, message_rate: int = 10):
        """
        Start the data pipeline
        Args:
            message_rate: Messages per second
        """
        print("\n=== Starting Data Pipeline ===")
        self.start_time = time.time()
        
        # Start producer
        self.producer.start_producing(rate=message_rate)
        
        # Start consumer
        self.consumer.start_consuming(self.producer.message_queue)
        
        print(f"✓ Pipeline running at {message_rate} messages/second")
    
    def stop(self):
        """
        Stop the data pipeline
        """
        print("\n=== Stopping Data Pipeline ===")
        
        # Stop producer first
        self.producer.stop()
        
        # Wait for queue to empty
        time.sleep(1)
        
        # Stop consumer
        self.consumer.stop()
        
        # Flush remaining buffers
        self._flush_buffers()
        
        # Calculate final metrics
        runtime = time.time() - self.start_time
        self.metrics['throughput_per_sec'] = self.metrics['messages_processed'] / max(runtime, 1)
        
        print("✓ Pipeline stopped")
    
    def get_metrics(self) -> Dict:
        """
        Get pipeline metrics
        """
        return {
            'messages_processed': self.metrics['messages_processed'],
            'messages_archived_s3': self.metrics['messages_archived'],
            'messages_stored_dynamodb': self.metrics['messages_stored_db'],
            'avg_latency_ms': round(self.metrics['pipeline_latency_ms'], 2),
            'throughput_per_sec': round(self.metrics['throughput_per_sec'], 2)
        }