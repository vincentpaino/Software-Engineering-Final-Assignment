# Author: Vincent Paino (Pawprint: vjpz6b)
# This file is writtten from the persepctive of student B
# 
# My partner is Quinn DeCota (Pawprint: qtdg8)
#

import pika
import xml.etree.ElementTree as ET

def factorial(n : int):
    if not isinstance(n, int) or n < 0:
        raise ValueError("Input must be a non-negative integer.")
   
    if n == 0:
        return 1  # Base case: 0! is 1
    
    result = 1
    current_number = n
    while current_number > 1:
        result *= current_number
        current_number -= 1
    return result

def send(msg : str):
    HOST = "murabbitmq.ghhsdadqfycscha9.northcentralus.azurecontainer.io"
    USER = "vjpz6b"
    PASSWORD = "vjpz6b"
    VHOST = "/"
    EXCHANGE = "STEP2_WORK_EXCHANGE"  # <- the exchange you found
    ROUTING_KEY = ""                 # adjust as needed


    credentials = pika.PlainCredentials(USER, PASSWORD)


    params = pika.ConnectionParameters(
        host=HOST,
        virtual_host=VHOST,
        credentials=credentials
    )


    connection = pika.BlockingConnection(params)
    channel = connection.channel()


    channel.exchange_declare(exchange=EXCHANGE, passive=True)


    channel.basic_publish(
        exchange=EXCHANGE,
        routing_key=ROUTING_KEY,
        body=f"{msg}"
    )


    print("Sent message")


    connection.close()


def listen():
    HOST = "murabbitmq.ghhsdadqfycscha9.northcentralus.azurecontainer.io"
    RABBITMQ_PORT = 5672


    USER = "vjpz6b"          # <- your username (NOT guest if remote)
    PASSWORD = "vjpz6b"      # <- your password
    #RABBITMQ_VHOST = "/"              # <- or your vhost name


    EXCHANGE = "STEP1_WORK_EXCHANGE"  # <- the exchange you found
    # If the exchange is type "topic", use "#" to get everything.
    # For "fanout" exchanges, routing_key is ignored.
    #ROUTING_KEY = "vjpz6b_STEP1"                 # adjust as needed
    #QUEUE_NAME0 = "qtdg8_STEP0"
    QUEUE_NAME1 = "vjpz6b_STEP1" #Listening on this queue

    credentials = pika.PlainCredentials(USER, PASSWORD)


    params = pika.ConnectionParameters(
        host=HOST,
        credentials=credentials,
        heartbeat=60
    )


    connection = pika.BlockingConnection(params)
    channel = connection.channel()


    # 1. Ensure the exchange exists
    channel.exchange_declare(exchange=EXCHANGE, passive=True)


    # 2. Create a temporary queue
    #queue = channel.queue_declare(queue="", exclusive=True)
    #queue_name = queue.method.queue
    #print(f"Listening on queue: {queue_name}")


    # 3. Bind queue → exchange
    #channel.queue_bind(exchange=EXCHANGE, queue=queue_name, routing_key=ROUTING_KEY)


    print(f"[*] Waiting for messages on exchange '{EXCHANGE}'...\n")


    # 4. Consume
    def callback(ch, method, properties, body):
        print("=== MESSAGE RECEIVED ===")
        print("Routing key:", method.routing_key)
        print("Body:", body.decode(errors='ignore'))
        print("========================\n")


        xml_str = body.decode(errors='ignore')


        root = ET.fromstring(xml_str.strip())


        # Determine operation: root.tag will be "Add" or "Multiply"
        operation = root.tag


        # Extract operands
        operands = [int(elem.text) for elem in root.findall("Operand")]

        result = factorial(operands[0])
        print(result)
        send(f"<Output><Result>{result}</Result><StudentA>qtdgd8</StudentA><StudentB>vjpz6b</StudentB></Output>")
        
        
    channel.basic_consume(queue=QUEUE_NAME1, on_message_callback=callback, auto_ack=True)


    channel.start_consuming()

listen()
