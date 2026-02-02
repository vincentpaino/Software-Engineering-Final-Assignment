import pika
import xml.etree.ElementTree as ET


def parse_message(xml_string):
    """Parse XML and return (operation, operands)"""
    root = ET.fromstring(xml_string)
    operation = root.tag
    operands = [int(op.text) for op in root.findall('Operand')]
    return operation, operands


def create_factorial_message(value):
    """Create the Factorial XML message for Student B"""
    return f"<Factorial><Operand>{value}</Operand></Factorial>"


def process_step0_messages(server, queue, credentials, port, partner_pawprint):
    """
    Listens on STEP0 queue, processes Add/Multiply messages,
    and sends Factorial messages to STEP1_WORK_EXCHANGE
    """
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=server, port=port, credentials=credentials))
    channel = connection.channel()

    def callback(ch, method, properties, body):
        message = body.decode()
        print(f" [x] Received: {message}")
        
        # Parse the XML
        operation, operands = parse_message(message)
        
        # Compute the result
        if operation == 'Mult':
            result = operands[0] * operands[1]
        elif operation == 'Add':
            result = operands[0] + operands[1]
        else:
            print(f" [!] Unknown operation: {operation}")
            return
        
        print(f" [x] Computed {operation}: {operands[0]} and {operands[1]} = {result}")
        
        # Create and send the Factorial message
        factorial_msg = create_factorial_message(result)
        
        channel.basic_publish(
            exchange='STEP1_WORK_EXCHANGE',
            routing_key=partner_pawprint,
            body=factorial_msg
        )
        print(f" [x] Sent to {partner_pawprint}: {factorial_msg}")

    channel.basic_consume(queue=queue, on_message_callback=callback, auto_ack=True)
    
    print(f' [*] Listening on {queue}. Press CTRL+C to exit.')
    channel.start_consuming()
    
    connection.close()


def main():
    username = 'vjpz6b'
    password = 'vjpz6b'
    credentials = pika.PlainCredentials(username, password)
    server = 'murabbitmq.ghhsdadqfycscha9.northcentralus.azurecontainer.io'
    port = 5672  # Note: 5762 not 5672
    
    my_queue = 'vjpz6b_STEP0'
    partner_pawprint = 'qtdgd8'  # Your partner's pawprint
    
    process_step0_messages(server, my_queue, credentials, port, partner_pawprint)


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print('\nInterrupted')