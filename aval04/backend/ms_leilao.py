########################################################
# PURPOSE: The application is responsible for managing #
#          requests to auction.                        #
########################################################
# AUTHORS: Fernando Abreu,                             #
#          Augusto Rosa                                #
########################################################
# DATE:    2025/11/09                                  #
########################################################
# VERSION: 1.0.0                                       #
########################################################

import threading
from flask import Flask, jsonify, request
import pika as rabbit
import datetime
import uuid
import json

# STATUS HTTP
OK           = 200
CREATED      = 201
ACCEPTED     = 202
NO_CONTENT   = 204
BAD_REQUEST  = 400
UNAUTHORIZED = 401
FORBIDDEN    = 403
NOT_FOUND    = 404

leiloes_ativos = []
leiloes_inativos = []
lock = threading.Lock()

############################ FLASK ############################

app = Flask(__name__)

@app.route('/criar-leilao', methods=['POST'])
def create_auction():
    # nome
    # descricao
    # valor
    # data_inicio
    # data_fim
    package = request.get_json()

    # Checking if the request is correct
    now = datetime.datetime.now()
    start_date = datetime.datetime.strptime(package['data_inicio'], "%d/%m/%Y %H:%M:%S")
    end_date = datetime.datetime.strptime(package['data_fim'], "%d/%m/%Y %H:%M:%S")

    if(now >= end_date):
        return jsonify({"error": "Data de fim eh antes da data atual."}), 400 # Bad Resquest
    if(start_date >= end_date):
        return jsonify({"error": "Data de inicio eh depois da data de fim."}), 400 # Bad Resquest
    
    package['ID'] = str(uuid.uuid4())
    data = json.dumps(package, sort_keys=True)

    if(start_date < now):
        threading.Thread(target=iniciar_leilao, name=package['ID'], daemon=True, args=(data, )).start()
    else:
        waiting_time = (start_date - now).total_seconds()
        threading.Timer(waiting_time, iniciar_leilao, args=(data, )).start()

    waiting_time = (end_date - now).total_seconds()
    threading.Timer(waiting_time, finalizar_leilao, args=(data, )).start()

    return jsonify({"status": "OK"}), 202 # Acception


@app.route('/leilao', methods=['GET'])
def get_auctions():
    return jsonify(leiloes_ativos), 200


############################ RabbitMQ ############################

def iniciar_leilao(data: str):
    broker_IP = 'localhost'
    address = rabbit.ConnectionParameters(broker_IP)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    channel.exchange_declare(exchange='direct_leilao', exchange_type='direct')

    channel.basic_publish(
        exchange='direct_leilao',
        routing_key='leilao_iniciado',
        body=data
    )
    with lock:
        leiloes_ativos.append(json.loads(data))

    connection.close()


def finalizar_leilao(data: str):
    broker_IP = 'localhost'
    address = rabbit.ConnectionParameters(broker_IP)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    channel.exchange_declare(exchange='direct_leilao', exchange_type='direct')

    channel.basic_publish(
        exchange='direct_leilao',
        routing_key='leilao_finalizado',
        body=data
    )

    package = json.loads(data)

    with lock:
        leiloes_inativos.append(package)
        leiloes_ativos.remove(package)

    connection.close()


if __name__ == '__main__':
    app.run(port=5001)
