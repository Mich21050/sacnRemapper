#!/usr/bin/env python3
"""
Simple sACN Remapper
Reads fixture data from input universes and remaps to multiple destinations
"""

import sacn
import time
import yaml
from typing import Dict, List


class FixtureMapping:
    def __init__(self, config: Dict):
        self.input_universe = config['input']['universe']
        self.input_start = config['input']['start_address']
        self.footprint = config['input']['footprint']
        self.destinations = config['destinations']
        
    def __repr__(self):
        return (f"FixtureMapping(U{self.input_universe}:{self.input_start}-"
                f"{self.input_start + self.footprint - 1} -> "
                f"{len(self.destinations)} destinations)")


class SACNRemapper:
    def __init__(self, config_file: str):
        self.config = self.load_config(config_file)
        self.mappings: List[FixtureMapping] = []
        self.receiver: sacn.sACNreceiver | None = None
        self.sender: sacn.sACNsender | None = None
        self.output_universes: set[int] = set()
        
        # Parse mappings
        for mapping_config in self.config['mappings']:
            mapping = FixtureMapping(mapping_config)
            self.mappings.append(mapping)
            
            # Track which universes we need to output to
            for dest in mapping.destinations:
                self.output_universes.add(dest['universe'])
        
        print(f"Loaded {len(self.mappings)} fixture mapping(s)")
        for mapping in self.mappings:
            print(f"  {mapping}")
    
    def load_config(self, config_file: str) -> Dict:
        """Load configuration from YAML file"""
        with open(config_file, 'r') as f:
            return yaml.safe_load(f)
    
    def start(self):
        """Start the remapper"""
        # Setup receiver
        self.receiver = sacn.sACNreceiver()
        
        # Listen to all input universes
        input_universes = set(m.input_universe for m in self.mappings)
        for universe in input_universes:
            self.receiver.join_multicast(universe)
            print(f"Listening on universe {universe}")
        
        # Setup sender
        self.sender = sacn.sACNsender()
        self.sender.start()
        
        # Activate output universes
        for universe in self.output_universes:
            self.sender.activate_output(universe)
            if self.sender[universe] is not None:
                self.sender[universe].multicast = True
            print(f"Sending to universe {universe}")
        
        # Register callback for each input universe
        for universe in input_universes:
            @self.receiver.listen_on('universe', universe=universe)
            def callback(packet):
                self.process_packet(packet)
        
        self.receiver.start()
        print("\nRemapper running. Press Ctrl+C to stop.\n")
        
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\nStopping remapper...")
            self.stop()
    
    def process_packet(self, packet):
        """Process incoming sACN packet and remap data"""
        if self.sender is None:
            return
            
        universe = packet.universe
        dmx_data = packet.dmxData
        
        # Find mappings for this universe
        for mapping in self.mappings:
            if mapping.input_universe == universe:
                # Extract fixture data
                start_idx = mapping.input_start - 1  # DMX is 1-indexed
                end_idx = start_idx + mapping.footprint
                fixture_data = dmx_data[start_idx:end_idx]
                
                # Send to all destinations
                for dest in mapping.destinations:
                    dest_universe = dest['universe']
                    dest_start = dest['start_address']
                    
                    # Get current DMX data for this universe
                    if self.sender[dest_universe] is None:
                        continue
                        
                    current_data = list(self.sender[dest_universe].dmx_data)
                    
                    # Update with remapped fixture data
                    dest_start_idx = dest_start - 1
                    for i, value in enumerate(fixture_data):
                        if dest_start_idx + i < 512:
                            current_data[dest_start_idx + i] = value
                    
                    # Send updated data
                    self.sender[dest_universe].dmx_data = tuple(current_data)
    
    def stop(self):
        """Stop the remapper"""
        if self.receiver:
            self.receiver.stop()
        if self.sender:
            self.sender.stop()


def main():
    config_file = "config.yaml"
    remapper = SACNRemapper(config_file)
    remapper.start()


if __name__ == "__main__":
    main()