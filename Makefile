.PHONY: help start stop restart logs clean rebuild

# Default target
.DEFAULT_GOAL := help

# Colors for output
BLUE := \033[0;34m
GREEN := \033[0;32m
YELLOW := \033[0;33m
RED := \033[0;31m
NC := \033[0m # No Color

help: ## Show this help message
	@echo "$(BLUE)DeBridge USDC Pipeline - Available Commands$(NC)"
	@echo "=============================================="
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "$(GREEN)%-20s$(NC) %s\n", $$1, $$2}'
	@echo ""

start: ## Start all services
	@echo "$(BLUE)🚀 Starting all services...$(NC)"
	@docker-compose up -d
	@echo "$(GREEN)✅ Services started!$(NC)"
	@echo ""
	@echo "$(BLUE)📊 Access points:$(NC)"
	@echo "  Grafana:     http://localhost:3000"
	@echo "  Temporal UI: http://localhost:8233"
	@echo ""
	@echo "$(YELLOW)💡 View logs: make logs$(NC)"

stop: ## Stop all services
	@echo "$(BLUE)🛑 Stopping all services...$(NC)"
	@docker-compose down
	@echo "$(GREEN)✅ Services stopped$(NC)"

restart: ## Restart all services
	@echo "$(BLUE)🔄 Restarting all services...$(NC)"
	@docker-compose restart
	@echo "$(GREEN)✅ Services restarted$(NC)"

logs: ## View logs from all services
	@docker-compose logs -f

logs-worker: ## View worker logs only
	@docker-compose logs -f worker

logs-client: ## View client logs only
	@docker-compose logs -f client

rebuild: ## Rebuild and restart worker and client
	@echo "$(BLUE)🔨 Rebuilding worker and client...$(NC)"
	@docker-compose up -d --build worker client
	@echo "$(GREEN)✅ Rebuild complete$(NC)"

clean: ## Stop services and remove all data
	@echo "$(RED)⚠️  This will remove all data!$(NC)"
	@read -p "Are you sure? (y/N): " confirm; \
	if [ "$$confirm" = "y" ] || [ "$$confirm" = "Y" ]; then \
		echo "$(BLUE)🧹 Cleaning up...$(NC)"; \
		docker-compose down -v; \
		echo "$(GREEN)✅ Cleanup complete$(NC)"; \
	else \
		echo "$(YELLOW)Cancelled$(NC)"; \
	fi

status: ## Show status of all services
	@docker-compose ps

build: ## Build the application
	@echo "$(BLUE)🔨 Building application...$(NC)"
	@npm run build
	@echo "$(GREEN)✅ Build complete$(NC)"

test: ## Run tests
	@echo "$(BLUE)🧪 Running tests...$(NC)"
	@npm test

install: ## Install dependencies
	@echo "$(BLUE)📦 Installing dependencies...$(NC)"
	@npm install
	@echo "$(GREEN)✅ Dependencies installed$(NC)"

dev-infra: ## Start only infrastructure (for local development)
	@echo "$(BLUE)🚀 Starting infrastructure services...$(NC)"
	@docker-compose up -d postgres temporal temporal-ui clickhouse grafana
	@echo "$(GREEN)✅ Infrastructure started$(NC)"
	@echo ""
	@echo "$(YELLOW)💡 Now you can run worker and client locally:$(NC)"
	@echo "  npm run build"
	@echo "  npm run worker"
	@echo "  npm run start"

quick-start: start ## Quick start: start services (requires pre-configured .env)
	@echo ""
	@echo "$(GREEN)✅ Pipeline is running!$(NC)"
	@echo ""
	@echo "$(BLUE)📊 Next steps:$(NC)"
	@echo "  1. Monitor progress: make logs"
	@echo "  2. View Grafana:     http://localhost:3000"
	@echo "  3. View Temporal UI: http://localhost:8233"

clickhouse-cli: ## Open ClickHouse CLI
	@docker exec -it clickhouse clickhouse-client

postgres-cli: ## Open PostgreSQL CLI
	@docker exec -it postgres psql -U temporal -d temporal

worker-shell: ## Open shell in worker container
	@docker exec -it debridge-worker sh
