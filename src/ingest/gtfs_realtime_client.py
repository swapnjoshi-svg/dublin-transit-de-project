# src/ingest/gtfs_realtime_client.py

import requests
from google.transit import gtfs_realtime_pb2
from google.protobuf.json_format import MessageToDict
from datetime import datetime
import logging

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class TfIRealtimeClient:
    """
    Client to fetch real-time transit data 
    from Transport for Ireland (TfI) GTFS-Realtime API.
    
    API Docs: https://developer.nationaltransport.ie/
    """

    BASE_URL = "https://api.nationaltransport.ie/gtfsr/v2"

    ENDPOINTS = {
        "trip_updates":       "/TripUpdates",
        "vehicle_positions":  "/Vehicles",
        "service_alerts":     "/Alerts"
    }

    def __init__(self, api_key: str):
        """
        Initialise the TfI client.
        
        Args:
            api_key: Your TfI API key from 
                     developer.nationaltransport.ie
        """
        if not api_key:
            raise ValueError("API key cannot be empty")
            
        self.api_key = api_key
        self.headers = {
            "x-api-key": self.api_key,
            "Cache-Control": "no-cache"
        }
        logger.info("TfIRealtimeClient initialised successfully")

    # -------------------------
    # Core Fetch Method
    # -------------------------

    def fetch_feed(self, feed_type: str) -> dict:
        """
        Fetch and parse a GTFS-Realtime feed.
        
        Args:
            feed_type: One of 'trip_updates', 
                      'vehicle_positions', 'service_alerts'
                      
        Returns:
            Parsed feed as Python dictionary
        """
        if feed_type not in self.ENDPOINTS:
            raise ValueError(
                f"Invalid feed type: {feed_type}. "
                f"Must be one of {list(self.ENDPOINTS.keys())}"
            )

        url = f"{self.BASE_URL}{self.ENDPOINTS[feed_type]}"
        
        logger.info(f"Fetching feed: {feed_type} from {url}")

        try:
            response = requests.get(
                url, 
                headers=self.headers,
                timeout=30
            )
            response.raise_for_status()

            # Parse the protobuf binary response
            feed = gtfs_realtime_pb2.FeedMessage()
            feed.ParseFromString(response.content)

            parsed = MessageToDict(feed)
            
            entity_count = len(parsed.get("entity", []))
            logger.info(f"Successfully fetched {entity_count} entities")
            
            return parsed

        except requests.exceptions.Timeout:
            logger.error(f"Request timed out for {feed_type}")
            raise
        except requests.exceptions.HTTPError as e:
            logger.error(f"HTTP error for {feed_type}: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error fetching {feed_type}: {e}")
            raise

    # -------------------------
    # Vehicle Positions
    # -------------------------

    def fetch_vehicle_positions(self) -> list:
        """
        Get current GPS positions of all vehicles.
        
        Returns:
            List of vehicle position records as dicts
        """
        data = self.fetch_feed("vehicle_positions")
        entities = data.get("entity", [])

        records = []
        for entity in entities:
            try:
                vehicle  = entity.get("vehicle", {})
                position = vehicle.get("position", {})
                trip     = vehicle.get("trip", {})

                records.append({
                    # Identifiers
                    "entity_id":              entity.get("id"),
                    "vehicle_id":             vehicle.get("vehicle", {}).get("id"),
                    "trip_id":                trip.get("tripId"),
                    "route_id":               trip.get("routeId"),
                    "direction_id":           trip.get("directionId"),
                    
                    # Position
                    "latitude":               position.get("latitude"),
                    "longitude":              position.get("longitude"),
                    "bearing":                position.get("bearing"),
                    "speed":                  position.get("speed"),
                    
                    # Status
                    "schedule_relationship":  trip.get("scheduleRelationship"),
                    "current_stop_sequence":  vehicle.get("currentStopSequence"),
                    "current_status":         vehicle.get("currentStatus"),
                    
                    # Timestamps
                    "event_timestamp":        vehicle.get("timestamp"),
                    "ingestion_timestamp":    datetime.utcnow().isoformat(),
                    
                    # Source
                    "feed_type":              "vehicle_positions",
                    "data_source":            "TfI_GTFS_RT"
                })
            except Exception as e:
                logger.warning(f"Skipping entity {entity.get('id')}: {e}")
                continue

        logger.info(f"Parsed {len(records)} vehicle position records")
        return records

    # -------------------------
    # Trip Updates
    # -------------------------

    def fetch_trip_updates(self) -> list:
        """
        Get trip updates including delays and cancellations.
        
        Returns:
            List of trip update records as dicts
        """
        data = self.fetch_feed("trip_updates")
        entities = data.get("entity", [])

        records = []
        for entity in entities:
            try:
                trip_update = entity.get("tripUpdate", {})
                trip        = trip_update.get("trip", {})

                # One record per stop time update
                for stop_update in trip_update.get("stopTimeUpdate", []):
                    records.append({
                        # Identifiers
                        "entity_id":              entity.get("id"),
                        "trip_id":                trip.get("tripId"),
                        "route_id":               trip.get("routeId"),
                        "direction_id":           trip.get("directionId"),
                        
                        # Schedule
                        "start_date":             trip.get("startDate"),
                        "start_time":             trip.get("startTime"),
                        "schedule_relationship":  stop_update.get(
                                                    "scheduleRelationship"
                                                  ),
                        
                        # Stop Info
                        "stop_sequence":          stop_update.get("stopSequence"),
                        "stop_id":                stop_update.get("stopId"),
                        
                        # Arrival
                        "arrival_delay":          stop_update.get(
                                                    "arrival", {}
                                                  ).get("delay"),
                        "arrival_time":           stop_update.get(
                                                    "arrival", {}
                                                  ).get("time"),
                        
                        # Departure
                        "departure_delay":        stop_update.get(
                                                    "departure", {}
                                                  ).get("delay"),
                        "departure_time":         stop_update.get(
                                                    "departure", {}
                                                  ).get("time"),
                        
                        # Timestamps
                        "ingestion_timestamp":    datetime.utcnow().isoformat(),
                        
                        # Source
                        "feed_type":              "trip_updates",
                        "data_source":            "TfI_GTFS_RT"
                    })
            except Exception as e:
                logger.warning(f"Skipping entity {entity.get('id')}: {e}")
                continue

        logger.info(f"Parsed {len(records)} trip update records")
        return records

    # -------------------------
    # Service Alerts
    # -------------------------

    def fetch_service_alerts(self) -> list:
        """
        Get service alerts (disruptions, cancellations).
        
        Returns:
            List of service alert records as dicts
        """
        data = self.fetch_feed("service_alerts")
        entities = data.get("entity", [])

        records = []
        for entity in entities:
            try:
                alert = entity.get("alert", {})

                # Get affected routes/stops
                informed_entities = alert.get("informedEntity", [])
                affected_routes = [
                    e.get("routeId") 
                    for e in informed_entities 
                    if e.get("routeId")
                ]
                affected_stops = [
                    e.get("stopId") 
                    for e in informed_entities 
                    if e.get("stopId")
                ]

                # Get alert text
                header = alert.get("headerText", {})
                description = alert.get("descriptionText", {})
                
                header_text = ""
                desc_text = ""
                
                if header.get("translation"):
                    header_text = header["translation"][0].get("text", "")
                if description.get("translation"):
                    desc_text = description["translation"][0].get("text", "")

                records.append({
                    # Identifiers
                    "entity_id":           entity.get("id"),
                    
                    # Alert Details
                    "cause":               alert.get("cause"),
                    "effect":              alert.get("effect"),
                    "header_text":         header_text,
                    "description_text":    desc_text,
                    
                    # Affected Services
                    "affected_routes":     str(affected_routes),
                    "affected_stops":      str(affected_stops),
                    "affected_count":      len(informed_entities),
                    
                    # Active Period
                    "active_period_start": alert.get(
                                            "activePeriod", [{}]
                                          )[0].get("start"),
                    "active_period_end":   alert.get(
                                            "activePeriod", [{}]
                                          )[0].get("end"),
                    
                    # Timestamps
                    "ingestion_timestamp": datetime.utcnow().isoformat(),
                    
                    # Source
                    "feed_type":           "service_alerts",
                    "data_source":         "TfI_GTFS_RT"
                })
            except Exception as e:
                logger.warning(f"Skipping alert {entity.get('id')}: {e}")
                continue

        logger.info(f"Parsed {len(records)} service alert records")
        return records

    # -------------------------
    # Helper Methods
    # -------------------------

    def fetch_all_feeds(self) -> dict:
        """
        Fetch all three feeds at once.
        
        Returns:
            Dictionary with all feed data
        """
        logger.info("Fetching all TfI feeds...")
        
        return {
            "vehicle_positions": self.fetch_vehicle_positions(),
            "trip_updates":      self.fetch_trip_updates(),
            "service_alerts":    self.fetch_service_alerts()
        }

    def test_connection(self) -> bool:
        """
        Quick test to verify API key and connection work.
        
        Returns:
            True if connection successful
        """
        try:
            data = self.fetch_feed("vehicle_positions")
            count = len(data.get("entity", []))
            logger.info(f"✅ Connection successful! Got {count} vehicles")
            return True
        except Exception as e:
            logger.error(f"❌ Connection failed: {e}")
            return False