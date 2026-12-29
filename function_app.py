"""Azure Functions v2 entry points. No work continues after an invocation."""

import azure.functions as func

import database
from app import app as flask_app
from app import run_job

app = func.FunctionApp(http_auth_level=func.AuthLevel.ANONYMOUS)


class FlaskMiddleware(func.WsgiMiddleware):
    def _handle_errors(self, wsgi_response):
        # The pinned adapter otherwise raises with the response body for every
        # 5xx, losing Flask's JSON and turning a readiness 503 into a host 500.
        if self._wsgi_error_buffer.tell():
            raise RuntimeError("WSGI application error")


def _https_app(environ, start_response):
    # Flex ingress requires HTTPS. Never trust a caller-supplied forwarded header.
    if database.production():
        environ["wsgi.url_scheme"] = "https"
    return flask_app.wsgi_app(environ, start_response)


@app.route(route="{*path}", methods=["GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS"])
def web(req: func.HttpRequest) -> func.HttpResponse:
    return FlaskMiddleware(_https_app).handle(req)


@app.queue_trigger(arg_name="msg", queue_name="lookups", connection="AzureWebJobsStorage")
def lookup_worker(msg: func.QueueMessage):
    run_job(msg.get_body().decode(), "lookups")


@app.queue_trigger(arg_name="msg", queue_name="imports", connection="AzureWebJobsStorage")
def import_worker(msg: func.QueueMessage):
    run_job(msg.get_body().decode(), "imports")


@app.queue_trigger(arg_name="msg", queue_name="lookups-poison", connection="AzureWebJobsStorage")
def lookup_poison(msg: func.QueueMessage):
    run_job(msg.get_body().decode(), "lookups", poison=True)


@app.queue_trigger(arg_name="msg", queue_name="imports-poison", connection="AzureWebJobsStorage")
def import_poison(msg: func.QueueMessage):
    run_job(msg.get_body().decode(), "imports", poison=True)
