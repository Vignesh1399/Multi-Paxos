#!/bin/bash

set -e  # Exit on any error

echo "Starting containers..."
docker-compose up -d

read -p "Press [Enter] to stop and destroy all resources..."

echo "Stopping and removing containers, networks and volumes..."
docker-compose down -v

echo "All Docker Compose resources destroyed."
