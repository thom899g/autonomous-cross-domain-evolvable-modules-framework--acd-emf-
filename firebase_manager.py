"""
Firebase State Manager for ACD-EMF
CRITICAL: Firebase is chosen over other databases because:
1. Real-time synchronization enables decentralized modules to stay in sync
2. Automatic scaling handles cross-domain module evolution
3. Offline persistence ensures resilience during network failures
4. Security rules allow fine-grained module-level permissions
"""

import json
import os
from typing import Any, Dict, Optional
from dataclasses import dataclass, asdict
from datetime import datetime
import logging

import firebase_admin
from firebase_admin import credentials, firestore
from firebase_admin.exceptions import FirebaseError

logger = logging.getLogger(__name__)

@dataclass
class ModuleState:
    """Standardized module state representation"""
    module_id: str
    domain: str
    performance_score: float
    optimization_cycle: int
    last_updated: datetime
    health_status: str  # 'HEALTHY', 'DEGRADED', 'FAILED'
    dependencies: Dict[str, Any]
    configuration: Dict[str, Any]

class FirebaseManager:
    """Manages Firebase connections and state operations for autonomous modules"""
    
    _instance = None
    _initialized = False
    
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
    
    def __init__(self):
        if not self._initialized:
            self._app = None
            self._db = None
            self._initialized = True
    
    def initialize(self, service_account_path: str, project_id: Optional[str] = None) -> None:
        """Initialize Firebase connection with error handling for edge cases"""
        if not os.path.exists(service_account_path):
            raise FileNotFoundError(
                f"Service account file not found at: {service_account_path}. "
                "Please ensure the file exists and contains valid credentials."
            )
        
        try:
            cred = credentials.Certificate(service_account_path)
            
            # Initialize with explicit error handling for duplicate apps
            try:
                self._app = firebase_admin.initialize_app(cred, {
                    'projectId': project_id
                } if project_id else None)
            except ValueError as e:
                if "default app" in str(e):
                    # App already initialized, get existing
                    self._app = firebase_admin.get_app()
                else:
                    raise
            
            self._db = firestore.client(app=self._app)
            logger.info("Firebase Firestore initialized successfully")
            
        except json.JSONDecodeError:
            logger.error("Invalid JSON in service account file")
            raise
        except FirebaseError as e:
            logger.error(f"Firebase initialization failed: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error during Firebase init: {e}")
            raise
    
    def save_module_state(self, state: ModuleState) -> bool:
        """Save module state to Firestore with transactional safety"""
        if self._db is None:
            logger.error("Firebase not initialized. Call initialize() first.")
            return False
        
        try:
            state_dict = asdict(state)
            # Convert datetime to Firestore timestamp
            if 'last_updated' in state_dict and isinstance(state_dict['last_updated'], datetime):
                state_dict['last_updated'] = state_dict['last_updated']
            
            doc_ref = self._db.collection('module_states').document(state.module_id)
            doc_ref.set(state_dict)
            
            # Cross-domain synchronization collection
            sync_ref = self._db.collection('cross_domain_sync').document(state.domain)
            sync_ref.set({
                'last_module_update': state.module_id,
                'timestamp': datetime.now(),
                'performance': state.performance_score
            }, merge=True)
            
            logger.debug(f"Saved state for module {state.module_id} in domain {state.domain}")
            return True
            
        except FirebaseError as e:
            logger.error(f"Firestore save failed for module {state.module_id}: {e}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error saving module state: {e}")
            return False
    
    def get_module_state(self, module_id: str) -> Optional[ModuleState]:
        """Retrieve module state with null checking"""
        if self._db is None:
            logger.error("Firebase not initialized")
            return None
        
        try:
            doc_ref = self._db.collection('module_states').document(module_id)
            doc = doc_ref.get()
            
            if doc.exists:
                data = doc.to_dict()
                # Handle missing fields with defaults
                return ModuleState(
                    module_id=data.get('module_id', module_id),
                    domain=data.get('domain', 'unknown'),
                    performance_score=data.get('performance_score', 0.0),
                    optimization_cycle=data.get('optimization_cycle', 0),
                    last_updated=data.get('last_updated', datetime.now()),
                    health_status=data.get('health_status', 'UNKNOWN'),
                    dependencies=data.get('dependencies', {}),
                    configuration=data.get('configuration', {})
                )
            return None
            
        except FirebaseError as e:
            logger.error(f"Failed to fetch state for module {module_id}: {e}")
            return None
    
    def get_cross_domain_modules(self, current_domain: str) -> Dict[str, Any]:
        """Retrieve module states from other domains for cross-learning"""
        if self._db is None:
            return {}
        
        try:
            # Query modules from other domains with performance above threshold
            modules_ref = self._db.collection('module_states')
            query = modules_ref.where('domain', '!=', current_domain)\
                              .where('health_status', '==', 'HEALTHY')\
                              .where('performance_score', '>=', 0.7)\
                              .limit(5)  # Prevent overload
            
            results = {}
            for doc in query.stream():
                data = doc.to_dict()
                results[doc.id] = {
                    'performance': data.get('performance_score', 0),
                    'config': data.get('configuration', {}),
                    '