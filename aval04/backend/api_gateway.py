########################################################
# PURPOSE: The application is responsible for handling #
#          customer requests.                          #
########################################################
# AUTHORS: Fernando Abreu,                             #
#          Augusto Rosa                                #
########################################################
# DATE:    2025/11/09                                  #
########################################################
# VERSION: 1.0.0                                       #
########################################################

# IMPORTS
import pika as rabbit
import datetime
import json
from flask import Flask, jsonify, request, render_template
from flask_sse import sse
import requests
import os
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

############################ FLASK ############################

TEMPLATE_FOLDER = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "frontend")

app = Flask(__name__, template_folder=TEMPLATE_FOLDER)
app.config['REDIS_URL'] = "redis://localhost:6379"
app.register_blueprint(sse, url_prefix='/stream')

@app.route("/")
def index():
    return render_template('frontend.html')

@app.route('/leilao', methods=['POST'])
def create_auction():
    # nome
    # descricao
    # valor
    # data_inicio "%d/%m/%Y %H:%M:%S"
    # data_fim    "%d/%m/%Y %H:%M:%S"
    package = request.get_json() # JSON -> DICT

    try:
        response = requests.post("http://localhost:5001/criar-leilao", json=package)
    except requests.exceptions.ConnectionError:
        print("Exception: ConnectionError (Leilao)")
        return jsonify({"error": "Erro na conexão do microservico Leilao."}), 404
    except Exception as e:
        print(f"Exception: {type(e).__name__}")
        return jsonify({"error": "Leilao nao criado."}), 400
    return jsonify(response.json()), response.status_code

@app.route('/leilao', methods=['GET'])
def get_active_auctions():
    try:
        response = requests.get("http://localhost:5001/leilao")
    except requests.exceptions.ConnectionError:
        print("Exception: ConnectionError")
        return jsonify({"error": "Erro na conexão do microservico Leilao."}), 404
    except Exception as e:
        print(f"Exception: {type(e).__name__}")
        return jsonify({"error": "Erro na requisicao do microservico Leilao."}), 404
    
    return jsonify(response.json()), response.status_code


@app.route('/lance', methods=['POST'])
def create_bid():
    # ID_leilao
    # ID_usuario
    # lance
    package = request.get_json()
    try:
        response = requests.post("http://localhost:5002/lance", json=package)
    except requests.exceptions.ConnectionError:
        print("Exception: ConnectionError")
        return jsonify({"error": "Erro na conexão do microservico Lance."}), 404
    except Exception as e:
        print(f"Exception: {type(e).__name__}")
        return jsonify({"error": "Erro na requisicao do microservico lance."}), 404
    
    return jsonify(response.json()), response.status_code

############################ RabbitMQ ############################
# CALLBACKS

def callback_lance_validado(ch, method, properties, body: bytes):
    #TODO
    # with app.app_context():
    #   sse.publish(data, channel=leilao_id)
    pass

def callback_lance_invalidado(ch, method, properties, body: bytes):
    #TODO
    pass

def callback_leilao_vencedor(ch, method, properties, body: bytes):
    #TODO
    pass

def callback_link_pagamento(ch, method, properties, body: bytes):
    #TODO
    pass

def callback_status_pagamento(ch, method, properties, body: bytes):
    #TODO
    pass

########################### FUNCTIONS ############################

def consumer():
    broker_IP = 'localhost'
    address = rabbit.ConnectionParameters(broker_IP)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    # Exchange
    channel.exchange_declare(exchange='direct_lance', exchange_type='direct')
    channel.exchange_declare(exchange='fanout_lance', exchange_type='fanout')
    channel.exchange_declare(exchange='direct_pagamento', exchange_type='direct')

    #Queue
    channel.queue_declare(queue='lance_validado', exclusive=False)
    channel.queue_declare(queue='lance_invalidado', exclusive=False)
    channel.queue_declare(queue='link_pagamento', exclusive=False)
    channel.queue_declare(queue='status_pagamento', exclusive=False)
    result = channel.queue_declare(queue='', exclusive=True)
    queue_name = result.method.queue

    # Bind
    channel.queue_bind(exchange='direct_lance', queue='lance_validado', routing_key='lance_validado')
    channel.queue_bind(exchange='direct_lance', queue='lance_invalidado', routing_key='lance_invalidado')
    channel.queue_bind(exchange='fanout_lance', queue=queue_name)
    channel.queue_bind(exchange='direct_pagamento', queue='link_pagamento', routing_key='link_pagamento')
    channel.queue_bind(exchange='direct_pagamento', queue='status_pagamento', routing_key='status_pagamento')


    channel.basic_consume(
        queue='lance_validado',
        on_message_callback=callback_lance_validado,
        auto_ack=False
    )

    channel.basic_consume(
        queue='lance_invalidado',
        on_message_callback=callback_lance_invalidado,
        auto_ack=False
    )

    channel.basic_consume(
        queue='link_pagamento',
        on_message_callback=callback_link_pagamento,
        auto_ack=False
    )

    channel.basic_consume(
        queue='status_pagamento',
        on_message_callback=callback_status_pagamento,
        auto_ack=False
    )

    channel.basic_consume(
        queue=queue_name,
        on_message_callback=callback_leilao_vencedor,
        auto_ack=False
    )

    channel.start_consuming()

if __name__ == '__main__':
    threading.Thread(target=consumer, name='Consumer', daemon=True).start()
    app.run(debug=True, port=5000)