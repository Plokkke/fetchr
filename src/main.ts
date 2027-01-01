import { setDefaultAutoSelectFamilyAttemptTimeout } from 'node:net';

import { NestFactory } from '@nestjs/core';
import { WsAdapter } from '@nestjs/platform-ws';
import { WinstonModule } from 'nest-winston';

import { configureAppModule } from '@/app.module';
import { loadEnv } from '@/environment';
import { installShutdownHandlers } from '@/helpers/shutdown';
import { LoggingInterceptor } from '@/interceptors/logging';
import { logger } from '@/services/logger';
import { StateStore } from '@/services/state-store';

/**
 * Node gives an IPv4 address 500 ms before moving on to IPv6, which a container often lacks: with
 * the line filled by downloads, a slow handshake was reported as a connect timeout.
 */
const CONNECT_ATTEMPT_TIMEOUT_MS = 8_000;

(async () => {
  setDefaultAutoSelectFamilyAttemptTimeout(CONNECT_ATTEMPT_TIMEOUT_MS);
  const env = loadEnv();

  const app = await NestFactory.create(configureAppModule(env), {
    logger: WinstonModule.createLogger({
      instance: logger,
    }),
  });

  app.useWebSocketAdapter(new WsAdapter(app));
  app.useGlobalInterceptors(new LoggingInterceptor());
  app.enableShutdownHooks();

  installShutdownHandlers(app, {
    onUncaught: () => {
      try {
        app.get(StateStore, { strict: false }).flushSync();
      } catch {
        /* ignore */
      }
    },
  });

  await app.listen(env.server.port);
  logger.info(`Application is running on: ${await app.getUrl()}`);
})();
