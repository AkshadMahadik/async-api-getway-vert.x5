package com.example.async_api_gateway;


import io.vertx.core.Future;
import io.vertx.core.VerticleBase;
import io.vertx.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Main entry point for the Vert.x application.
 * Deploys the AggregatorVerticle which handles HTTP requests.
 */
public class MainVerticle extends VerticleBase {

  private static final Logger log = LoggerFactory.getLogger(MainVerticle.class);

  public static void main(String[] args) {
    Vertx vertx = Vertx.vertx();
    vertx.deployVerticle(new MainVerticle())
      .onSuccess(id -> log.info("MainVerticle deployed successfully with ID: {}", id))
      .onFailure(err -> {
        log.error("Failed to deploy MainVerticle", err);
        System.exit(1);
      });
  }

  @Override
  public Future<Void> start() {
    log.info("Starting MainVerticle...");

    // Deploy AggregatorVerticle and return its Future
    return vertx.deployVerticle(new AggregatorVerticle())
      .onSuccess(id -> log.info("AggregatorVerticle deployed successfully with ID: {}", id))
      .onFailure(err -> log.error("Failed to deploy AggregatorVerticle", err))
      .mapEmpty();
  }

  @Override
  public Future<Void> stop() {
    log.info("Stopping MainVerticle...");
    return Future.succeededFuture();
  }
}
