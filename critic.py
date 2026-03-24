import json
import requests
from confluent_kafka import Consumer, Producer
from prometheus_client import start_http_server, Counter

EVALUATIONS_TOTAL = Counter(
    'critic_evaluations_total', 
    'Total number of AI evaluations performed', 
    ['status'] # This allows us to filter by PASS or FAIL in Grafana
)

KAFKA_BROKER = 'kafka-service:9092'
VLLM_URL = 'http://host.minikube.internal:11434/v1/chat/completions'

start_http_server(8000)
print("Prometheus metrics server started on port 8000")

consumer = Consumer({
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': 'senior-critic-group',
    'auto.offset.reset': 'earliest' # Read from the beginning if we missed anything
})
consumer.subscribe(['agent-logs'])

producer = Producer({'bootstrap.servers': KAFKA_BROKER})

def delivery_report(err, msg):
    """Callback to confirm our evaluation was saved to Kafka safely."""
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Evaluation safely stored in topic: {msg.topic()}")

print("Senior Critic Agent is online and listening to the data highway...")

try:
    while True:
        # Check for new agent logs (Wait up to 1 second)
        msg = consumer.poll(1.0)

        if msg is None:
            continue # Highway is empty, loop again
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        # --- NEW MESSAGE DETECTED ---
        raw_data = msg.value().decode('utf-8')
        print(f"\n[NEW EVENT] Received Agent Log: {raw_data}")

        try:
            log_data = json.loads(raw_data)
        except json.JSONDecodeError:
            print("Invalid JSON received, skipping.")
            continue

        reasoning = log_data.get("reasoning", "")

        # --- CALL vLLM FOR INFERENCE ---
        print("Sending reasoning to vLLM cluster for evaluation...")
        payload = {
            "model": "gemma3",
            "messages": [
                {"role": "system", "content": "You are a strict evaluator. Reply with ONLY the word PASS or FAIL based on if the user provided a good reason."},
                {"role": "user", "content": reasoning}
            ],
            "stream": False
        }
        
        try:
            # We hit the REAL Ollama server now! (Increased timeout so it has time to think)
            response = requests.post(VLLM_URL, json=payload, timeout=30)
            response.raise_for_status() # This will catch any HTTP errors (like a 404 or 500)
            
            # Extract the actual text from the LLM's response
            llm_response_data = response.json()
            llm_grade = llm_response_data['choices'][0]['message']['content'].strip()
            
            print(f"Gemma3 computed this response: {llm_grade}")

            # Now we use the LLM's ACTUAL answer to set our status!
            if "PASS" in llm_grade.upper():
                score, status = 10.0, "PASS"
                # Increment the PASS counter
                EVALUATIONS_TOTAL.labels(status='PASS').inc()
            else:
                score, status = 2.0, "FAIL"
                # Increment the FAIL counter
                EVALUATIONS_TOTAL.labels(status='FAIL').inc()
                
            print(f"Evaluation Complete: {status} (Score: {score})")

        except Exception as e:
            print(f"LLM Inference Error: {e}")
            continue

        # --- PUBLISH THE RESULT ---
        eval_result = {
            "original_agent_id": log_data.get("agent_id", "unknown"),
            "evaluator": "Senior_Critic_V1",
            "score": score,
            "status": status
        }

        # Push the grade into the eval-results topic
        producer.produce(
            'eval-results', 
            key=str(log_data.get("agent_id", "unknown")), 
            value=json.dumps(eval_result),
            callback=delivery_report
        )
        producer.poll(0) # Force the producer to check the delivery callback

except KeyboardInterrupt:
    print("\nShutting down Senior Critic Agent safely...")
finally:
    consumer.close()
    producer.flush() # Ensure all final grades are sent to Kafka before the script dies