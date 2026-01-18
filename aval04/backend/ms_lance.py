########################################################
# PURPOSE: The application is responsible for managing #
#          bid requests.                               #
########################################################
# AUTHORS: Fernando Abreu,                             #
#          Augusto Rosa                                #
########################################################
# DATE:    2025/11/10                                  #
########################################################
# VERSION: 1.0.0                                       #
########################################################

# IMPORTS
from flask import Flask, request, jsonify
import requests
import pika as rabbit
import json
import threading

# STATUS HTTP
OK           = 200
CREATED      = 201
ACCEPTED     = 202
NO_CONTENT   = 204
BAD_REQUEST  = 400
UNAUTHORIZED = 401
FORBIDDEN    = 403
NOT_FOUND    = 404

# GLOBAL VARIABLE
leiloes_ativos = {}
leiloes_inativos = {}
lock = threading.Lock()

############################ FLASK ############################

app = Flask(__name__)

@app.route('/lance', methods=['POST'])
def lance_feito():
    # ID_leilao
    # ID_usuario
    # lance
    package = request.get_json() # JSON -> DICT

    broker_IP = 'localhost'
    address = rabbit.ConnectionParameters(broker_IP)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    channel.exchange_declare(exchange='direct_lance', exchange_type='direct')

    # Is activate auction?
    if package['ID_leilao'] in leiloes_ativos:
        leilao = leiloes_ativos[package['ID_leilao']]
    else:
        channel.basic_publish(
            exchange='direct_lance',
            routing_key='lance_invalidado',
            body=json.dumps(package ,sort_keys=True)
        )
        connection.close()
        return jsonify({"error": "Leilão Não existe"}), NOT_FOUND

    # Is the bid valid?
    if 'lance' in  leilao:
        if leilao['lance'] >= package['lance']:
            channel.basic_publish(
                exchange='direct_lance',
                routing_key='lance_invalidado',
                body=json.dumps(package ,sort_keys=True)
            )
            connection.close()
            return jsonify({"error": "Lance efetuado é menor do que o maior lance."}), BAD_REQUEST
    else:
        if leilao['valor'] > package['lance']:
            channel.basic_publish(
                exchange='direct_lance',
                routing_key='lance_invalidado',
                body=json.dumps(package ,sort_keys=True)
            )
            connection.close()
            return jsonify({"error": "Lance efetuado menor do que valor inicial."}), BAD_REQUEST
    
    leilao['lance'] = package['lance']
    leilao['ID_vencedor'] = package['ID_usuario']

    channel.basic_publish(
        exchange='direct_lance',
        routing_key='lance_validado',
        body=json.dumps(package ,sort_keys=True)
    )
    connection.close()
    return jsonify(''), ACCEPTED

############################ RabbitMQ ############################

# CALLBACKS
def callback_leilao_iniciado(ch, method, properties, body: bytes):
    # nome
    # descricao
    # valor
    # data_inicio
    # data_fim
    # ID
    package = json.loads(body.decode('utf-8'))
    with lock:
        leiloes_ativos[package['ID']] = package
    ch.basic_ack(delivery_tag=method.delivery_tag)

def callback_leilao_finalizado(ch, method, properties, body: bytes):
    # nome
    # descricao
    # valor
    # data_inicio
    # data_fim
    # ID
    response = {}
    package = json.loads(body.decode('utf-8'))
    with lock:
        leilao = leiloes_ativos.pop(package['ID'])
        leiloes_inativos[package['ID']] = leilao

    # Winner
    if('ID_vencedor' not in leilao):
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    data = {}
    data['ID_leilao'] = leilao['ID']
    data['lance'] = leilao['lance']
    data['ID_usuario'] = leilao['ID_vencedor']

    broker_IP = 'localhost'
    address = rabbit.ConnectionParameters(broker_IP)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    # Exchange
    channel.exchange_declare(exchange='fanout_lance', exchange_type='fanout')

    channel.basic_publish(
        exchange='fanout_lance',
        routing_key='',
        body=json.dumps(data, sort_keys=True)
    )

    connection.close()
    ch.basic_ack(delivery_tag=method.delivery_tag)
    
# FUNCTIONS

def consumer():
    broker_IP = "localhost"
    address = rabbit.ConnectionParameters(broker_IP)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    # Exchange
    channel.exchange_declare(exchange='direct_leilao', exchange_type='direct')

    # Queue
    channel.queue_declare(queue='leilao_iniciado', exclusive=False)
    channel.queue_declare(queue='leilao_finalizado', exclusive=False)

    # Bind
    channel.queue_bind(queue='leilao_iniciado', exchange='direct_leilao', routing_key='leilao_iniciado')
    channel.queue_bind(queue='leilao_finalizado', exchange='direct_leilao', routing_key='leilao_finalizado')

    # Queues being listened to by consumers
    channel.basic_consume(
        queue='leilao_iniciado',
        on_message_callback=callback_leilao_iniciado,
        auto_ack=False
    )

    channel.basic_consume(
        queue='leilao_finalizado',
        on_message_callback=callback_leilao_finalizado,
        auto_ack=False
    )

    channel.start_consuming()

if __name__ == '__main__':
    threading.Thread(target=consumer, name='Consumer', daemon=True).start()
    app.run(port=5002)