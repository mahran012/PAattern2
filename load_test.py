from locust import HttpUser, task, between, constant_pacing
import json
import random
import uuid
from datetime import datetime

class TraderUser(HttpUser):
    wait_time = between(1, 3)  # Wait 1-3 seconds between requests
    
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.trader_ids = []
        self.account_ids = []
        self.subscription_ids = []
        self.setup_initial_data()
    
    def setup_initial_data(self):
        """Create initial traders, accounts, and subscriptions for testing"""
        # Create traders (up to 1000 as per requirements)
        for i in range(5):  # Creating 5 traders for testing
            trader_data = {
                "name": f"Trader {i}",
                "email": f"trader{i}@example.com",
                "isTrader": True
            }
            response = self.client.post("/traders", json=trader_data)
            if response.status_code == 201:
                trader_response = response.json()
                self.trader_ids.append(trader_response.get("id") or trader_response.get("id"))
        
        # Create users (followers) and their accounts
        for i in range(20):  # Creating 20 followers for testing
            user_data = {
                "name": f"Follower {i}",
                "email": f"follower{i}@example.com",
                "isTrader": False
            }
            response = self.client.post("/users", json=user_data)
            if response.status_code == 201:
                user_response = response.json()
                user_id = user_response.get("id") or user_response.get("id")
                
                # Create account for the user
                account_data = {
                    "userId": user_id,
                    "accountNumber": f"ACC{i:06d}",
                    "initialBalance": 10000.00  # $10,000 starting balance
                }
                account_response = self.client.post("http://localhost:3004/accounts", json=account_data)
                if account_response.status_code == 201:
                    account_resp = account_response.json()
                    self.account_ids.append({
                        "user_id": user_id,
                        "account_id": account_resp.get("id") or account_resp.get("id"),
                        "account_number": account_resp.get("accountNumber")
                    })
        
        # Create subscriptions connecting followers to traders
        for i, account_info in enumerate(self.account_ids):
            if len(self.trader_ids) > 0:
                trader_idx = i % len(self.trader_ids)
                subscription_data = {
                    "userId": account_info["user_id"],
                    "userAccountNumber": account_info["account_number"],
                    "traderId": self.trader_ids[trader_idx],
                    "traderAccountNumber": f"TACC{trader_idx:06d}",
                    "timestamp": datetime.utcnow().isoformat() + "Z"
                }
                response = self.client.post("/subscriptions", json=subscription_data)
                if response.status_code == 201:
                    self.subscription_ids.append(response.json())
    
    @task(10)  # This task will be called 10 times more frequently than others
    def send_trade_signal(self):
        """Send trade signals to simulate trader activity"""
        if not self.trader_ids:
            return
            
        # Select a random trader
        trader_id = random.choice(self.trader_ids)
        
        # Generate random trade signal
        trade_signal = {
            "traderId": trader_id,
            "symbol": random.choice(["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "META", "NVDA"]),
            "side": random.choice(["BUY", "SELL"]),
            "quantity": random.randint(1, 100),  # 1-100 shares
            "price": round(random.uniform(50.0, 500.0), 2),  # $50-$500 per share
            "timestamp": datetime.utcnow().isoformat() + "Z"
        }
        
        response = self.client.post("/trade-signal", json=trade_signal)
        
        if response.status_code != 201:
            print(f"Error sending trade signal: {response.status_code}, {response.text}")
    
    @task(3)
    def get_traders(self):
        """Get list of traders"""
        self.client.get("/traders")
    
    @task(2)
    def get_users(self):
        """Get list of users"""
        self.client.get("/users")
    
    @task(1)
    def get_subscriptions(self):
        """Get list of subscriptions"""
        if self.account_ids:
            # Get subscriptions for a random user
            random_user_account = random.choice(self.account_ids)
            user_id = random_user_account["user_id"]
            self.client.get(f"/subscriptions/user/{user_id}")


class FollowerUser(HttpUser):
    wait_time = between(2, 5)
    
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.account_ids = []
        self.setup_follower_accounts()
    
    def setup_follower_accounts(self):
        """Setup follower accounts for testing"""
        # In a real scenario, followers would have accounts already created
        # For load testing, we'll just prepare a list of account IDs
        for i in range(10):
            self.account_ids.append(f"ACC{i:06d}")
    
    @task(5)
    def check_account_balance(self):
        """Check account balances"""
        if self.account_ids:
            # Use a fixed account ID for testing since we don't create them in this user class
            # In real scenario, we would use actual account IDs
            # For this test, we'll just call a placeholder
            pass
    
    @task(2)
    def get_user_subscriptions(self):
        """Get user subscriptions"""
        # This would be called with actual user ID in a real scenario
        pass


class ExchangeProxyUser(HttpUser):
    wait_time = between(1, 2)
    
    @task(8)
    def health_check(self):
        """Check exchange proxy health"""
        self.client.get("http://localhost:3003/health")
    
    @task(4)
    def get_config(self):
        """Get exchange proxy configuration"""
        self.client.get("http://localhost:3003/config")


class AccountingUser(HttpUser):
    wait_time = between(3, 6)
    
    @task(6)
    def get_accounts(self):
        """Get all accounts"""
        self.client.get("http://localhost:3004/accounts")
    
    @task(3)
    def get_account_balance(self):
        """Get specific account balance (placeholder)"""
        # In a real scenario, we would use actual account IDs
        pass


class CopyEngineUser(HttpUser):
    wait_time = between(2, 4)
    
    @task(4)
    def get_sagas(self):
        """Get all saga states"""
        self.client.get("http://localhost:3005/sagas")
    
    @task(2)
    def get_orders_for_trader(self):
        """Get orders for a specific trader (placeholder)"""
        # In a real scenario, we would use actual trader IDs
        pass