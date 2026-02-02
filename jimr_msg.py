#!/usr/bin/env python

# server: murabbitmq.ghhsdadqfycscha9.northcentralus.azurecontainer.io

# My queues:
# vjpz6b_STEP0 -- has 100 messages
# vjpz6b_STEP1 -- has 0 messages

import pika, sys, os
import xml.etree.ElementTree as ET

# NOTE: This code is written from the perspective of student B as outlined in the assignment

# sends a message to the exhange sent as parameter, no need for a routing key
def send_message(message, server, queue, credentials, port, exchange):

   #channel.queue_declare(queue='vjpz6b')
   # connect
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=server, port=port, credentials=credentials))
    
    channel = connection.channel()

    channel.basic_publish(exchange=exchange, 
                          routing_key='', 
                          body=message)
    
    print(f" [x] Sent {message}")
    connection.close()
    
    
def receive_message(server, queue, credentials, port):
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=server, port=port, credentials=credentials))
    channel = connection.channel()

    messages = []

    def callback(ch, method, properties, body):
        message = body.decode()
        print(f" [x] Received {message}")
        messages.append(message)
        
        # Stop consuming after receiving one message
        #channel.stop_consuming()

    channel.basic_consume(queue=queue, on_message_callback=callback, auto_ack=True)
    
    print(' [*] Waiting for messages...')
    channel.start_consuming()
    
    connection.close()
    
    return messages[0] if messages else None
    
# process all messages continuously
def process_all_messages(server, queue, credentials, port, process_func):
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=server, port=port, credentials=credentials))
    channel = connection.channel()

    def callback(ch, method, properties, body):
        message = body.decode()
        print(f" [x] Received {message}")
        process_func(message)  # Your processing logic here

    channel.basic_consume(queue=queue, on_message_callback=callback, auto_ack=True)
    
    print(' [*] Waiting for messages. Press CTRL+C to exit.')
    channel.start_consuming()
    

def parse_xml(xml_string):
    root = ET.fromstring(xml_string)
    operation = root.tag  # 'Multiply', 'Add', or 'Factorial'
    operands = [int(op.text) for op in root.findall('Operand')]
    
    return operation, operands

def compute_factorial(n):
    if (n == 0):
        return 1
    else:
        return n * compute_factorial(n - 1)
    
def send_result_with_xml(result, server, queue, credentials, port, exchange):
    exchange = 'STEP2_WORK_EXCHANGE'
    message = f'<Output><Result>{result}</Result><StudentA>qtdgd8</StudentA><StudentB>vjpz6b</StudentB></Output>'
    send_message(message, server, queue, credentials, port, exchange)
    

# receiving
def main():
    username = 'vjpz6b'
    password = 'vjpz6b'
    credentials = pika.PlainCredentials(username, password)
    message = '<Multiply><Operand>2</Operand><Operand>10</Operand></Multiply>'
    queue = 'qtdgd8_STEP0' #'vjpz6b_STEP0' 'vjpz6b_STEP1' 'qtdgd8_STEP0' 'qtdgd8_STEP1'
    exchange = 'STEP0_WORK_EXCHANGE' # 'STEP0_WORK_EXCHANGE'
    server = 'murabbitmq.ghhsdadqfycscha9.northcentralus.azurecontainer.io'
    port = 5672
    send_message(message, server, queue, credentials, port, exchange)
    #msg = receive_message(server, queue, credentials, port)
    #print(msg)
    #operation, operands = parse_message(msg)


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print('Interrupted')
        try:
            sys.exit(0)
        except SystemExit:
            os._exit(0)
    
