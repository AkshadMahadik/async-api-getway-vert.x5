package com.example.async_api_gateway;


import io.vertx.core.Future;
import io.vertx.core.VerticleBase;
import io.vertx.core.http.HttpHeaders;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.client.WebClient;
import io.vertx.ext.web.client.WebClientOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Main verticle that handles the /aggregate endpoint.
 * Makes parallel calls to external APIs and aggregates responses.
 */
public class AggregatorVerticle extends VerticleBase {

  private static final Logger log = LoggerFactory.getLogger(AggregatorVerticle.class);

  private WebClient webClient;
  private SimpleCircuitBreaker postBreaker;
  private SimpleCircuitBreaker usersBreaker;

  // Task 2 C(External API endpoints)
  private static final String POSTS_URL = "https://jsonplaceholder.typicode.com/posts/1";
  private static final String USERS_URL = "https://jsonplaceholder.typicode.com/users/1";

  // Configuration
  private static final int SERVER_PORT = 8080;
  private static final long TIMEOUT_MS = 5000;

  @Override
  public Future<Void> start() {
    log.info("Starting AggregatorVerticle...");

    // Initialize WebClient with options
    WebClientOptions options = new WebClientOptions()
      .setKeepAlive(true)
      .setTrustAll(true);

    webClient = WebClient.create(vertx, options);

    // Initialize circuit breakers
    postBreaker = new SimpleCircuitBreaker("posts", 3, Duration.ofSeconds(10));
    usersBreaker = new SimpleCircuitBreaker("users", 3, Duration.ofSeconds(10));

    // Setup router
    Router router = Router.router(vertx);

    // Health check endpoint
    router.get("/health").handler(this::handleHealthCheck);

    // Main aggregation endpoint Task 2
    router.get("/aggregate").handler(this::handleAggregate);

    // Circuit breaker status endpoint (for monitoring)
    router.get("/status").handler(this::handleStatus);

    // Start HTTP server - returns Future directly Task 1
    return vertx.createHttpServer()
      .requestHandler(router)
      .listen(SERVER_PORT)
      .onSuccess(server -> log.info("HTTP server started on port {}", SERVER_PORT))
      .onFailure(err -> log.error("Failed to start HTTP server", err))
      .mapEmpty(); // Convert Future<HttpServer> to Future<Void>
  }

  /**
   * Health check endpoint
   */
  private void handleHealthCheck(RoutingContext ctx) {
    JsonObject health = new JsonObject()
      .put("status", "UP")
      .put("timestamp", System.currentTimeMillis());

    ctx.response()
      .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
      .setStatusCode(200)
      .end(health.encodePrettily());
  }

  /**
   * Circuit breaker status endpoint
   */
  private void handleStatus(RoutingContext ctx) {
    JsonObject status = new JsonObject()
      .put("posts_circuit", new JsonObject()
        .put("state", postBreaker.getState())
        .put("info", postBreaker.toString()))
      .put("users_circuit", new JsonObject()
        .put("state", usersBreaker.getState())
        .put("info", usersBreaker.toString()));

    ctx.response()
      .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
      .setStatusCode(200)
      .end(status.encodePrettily());
  }

  /**
   * Main aggregation handler - makes parallel API calls
   */
  private void handleAggregate(RoutingContext ctx) {
    long startTime = System.currentTimeMillis();
    log.info("Received /aggregate request from {}", ctx.request().remoteAddress());

    // Task 2 B(Two Parallel HTTP Requests)  & Task 3 Non-blocking and Asynchronous Execution
    Future<JsonObject> postFuture = callExternalApi(POSTS_URL, postBreaker);
    Future<JsonObject> userFuture = callExternalApi(USERS_URL, usersBreaker);

    Future.all(postFuture, userFuture).onComplete(ar -> {
      long duration = System.currentTimeMillis() - startTime;

      if (ar.succeeded()) {
        JsonObject postObj = postFuture.result();
        JsonObject userObj = userFuture.result();
        //Task 2 D (Extract title and name)
        String title = postObj.getString("title", "N/A");
        String name = userObj.getString("name", "Unknown");
        // Task 2 E(Return JSON Response in Required Format)
        JsonObject aggregated = new JsonObject()
          .put("post_title", title)
          .put("author_name", name)
          .put("response_time_ms", duration);

        log.info("Successfully aggregated data in {}ms", duration);

        ctx.response()
          .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
          .setStatusCode(200)
          .end(aggregated.encodePrettily());
      } else {
        // Handle failure
        Throwable cause = ar.cause();
        log.error("Failed to aggregate upstream data (took {}ms)", duration, cause);

        JsonObject err = new JsonObject()
          .put("error", "Failed to retrieve upstream data")
          .put("details", cause == null ? "unknown" : cause.getMessage())
          .put("response_time_ms", duration);

        ctx.response()
          .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
          .setStatusCode(502) // Bad gateway
          .end(err.encodePrettily());
      }
    });
  }

  /**
   * Calls an external API URL (GET) and returns a Future of parsed JsonObject.
   * Uses the provided SimpleCircuitBreaker to gate calls.
   */
  private Future<JsonObject> callExternalApi(String url, SimpleCircuitBreaker breaker) {
    if (!breaker.allowRequest()) {
      log.warn("Circuit breaker {} is {}, rejecting request to {}",
        breaker.getName(), breaker.getState(), url);
      return Future.failedFuture("circuit_open: " + breaker.getName());
    }

    log.debug("Calling external API: {}", url);

    // Use WebClient to perform GET
    return webClient
      .getAbs(url)
      .timeout(TIMEOUT_MS)
      .send()
      .compose(response -> {
        int status = response.statusCode();
        log.debug("Received response from {} with status {}", url, status);

        if (status >= 200 && status < 300) {
          try {
            JsonObject body = response.bodyAsJsonObject();
            breaker.recordSuccess();
            log.debug("Successfully parsed JSON from {}", url);
            return Future.succeededFuture(body);
          } catch (Exception e) {
            breaker.recordFailure();
            log.error("Invalid JSON from {}", url, e);
            return Future.failedFuture("invalid_json: " + e.getMessage());
          }
        } else {
          breaker.recordFailure();
          log.warn("Upstream {} returned non-2xx status: {}", url, status);
          return Future.failedFuture("upstream_status_" + status);
        }
      })
      .recover(err -> {
        breaker.recordFailure();
        log.error("Failed to call upstream {}", url, err);
        return Future.failedFuture(err);
      });
  }

  @Override
  public Future<Void> stop() {
    log.info("Stopping AggregatorVerticle...");
    if (webClient != null) {
      webClient.close();
    }
    return Future.succeededFuture();
  }
}
