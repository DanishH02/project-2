#!/bin/bash
# Script per fermare e pulire tutti i servizi

echo "Arresto servizi..."
docker-compose down

echo ""
read -p "Vuoi eliminare anche i volumi (dati persistenti)? [y/N] " -n 1 -r
echo ""

if [[ $REPLY =~ ^[Yy]$ ]]; then
  echo "Eliminazione volumi..."
  docker-compose down -v
  echo "Volumi eliminati"
fi

echo ""
echo "Teardown completato"
