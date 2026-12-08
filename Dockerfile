FROM php:8.4-cli
RUN apt-get update && apt-get install -y libpq-dev unzip git && docker-php-ext-install pdo_pgsql
COPY --from=composer:2 /usr/bin/composer /usr/bin/composer
