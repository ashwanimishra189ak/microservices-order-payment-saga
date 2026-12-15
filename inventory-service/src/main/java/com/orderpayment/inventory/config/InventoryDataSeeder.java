package com.orderpayment.inventory.config;

import com.orderpayment.inventory.domain.InventoryItem;
import com.orderpayment.inventory.repository.InventoryItemRepository;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@Profile("!test")
public class InventoryDataSeeder implements CommandLineRunner {

    private final InventoryItemRepository itemRepository;

    public InventoryDataSeeder(InventoryItemRepository itemRepository) {
        this.itemRepository = itemRepository;
    }

    @Override
    public void run(String... args) {
        if (itemRepository.count() == 0) {
            itemRepository.saveAll(List.of(
                    new InventoryItem("SKU-LAPTOP", "Developer Laptop", 25),
                    new InventoryItem("SKU-MONITOR", "27-inch 4K Monitor", 40),
                    new InventoryItem("SKU-KEYBOARD", "Mechanical Keyboard", 100)
            ));
        }
    }
}
