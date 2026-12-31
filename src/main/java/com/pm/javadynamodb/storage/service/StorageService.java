package com.pm.javadynamodb.storage.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pm.javadynamodb.exception.PartitionKeyMissingException;
import com.pm.javadynamodb.exception.SortKeyMissingException;
import com.pm.javadynamodb.exception.TableAlreadyExistsException;
import com.pm.javadynamodb.core.model.Item;
import com.pm.javadynamodb.core.model.Key;
import com.pm.javadynamodb.core.model.Table;
import com.pm.javadynamodb.exception.TableNotFoundException;
import com.pm.javadynamodb.storage.wal.OperationType;
import com.pm.javadynamodb.storage.wal.WALEntry;
import jakarta.annotation.PostConstruct;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.stream.Stream;

@Service
public class StorageService {

    private static final String WAL_FILE_NAME = "wal.log";
    // a thread safe map to hold all our tables. Key for this map is the table name
    // this is the entire db
    private final Map<String, Table> tables = new ConcurrentHashMap<>();

    /**
    * Full Database structure explained with analogy
    *
    * there is a hotel with many buildings and then 1 building is a table and a floor is the
    * partition key and the exact room number is sort key.
    * and the item is a guest in the room. and the guest's name, age, and details are the attributes
    * if yes then why the Map<String, Object> attributes; has String key? it is name of the attribute
    * like String = luggage and Value (object) as list ["sunscreen", "laptop", "clothes"]
    * and every item is given a primary key(partition and sortKey) to locate where the guests (items) are
    */

    private final WALService walService;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public StorageService(WALService walService) {
        this.walService = walService;
    }

    /**
     * This method is automatically called by Spring after the service is created.
     * This is where we'll replay the WAL to recover our state.
     */
    @PostConstruct
    public void replayWalOnStartup() {
        System.out.println("Starting WAL replay...");

        try(Stream<String> lines = Files.lines(Paths.get(WAL_FILE_NAME))) {
            lines.forEach(line -> {
                try {
                    WALEntry entry = objectMapper.readValue(line, WALEntry.class);
                    // replay the operation without writing to WAL again
                    applyLogEntry(entry);
                } catch (Exception e) {
                    System.err.println("Failed to replay WAL entry: " + line);
                    e.printStackTrace();
                }
            });
        } catch (IOException e) {
            // This is expected if the file doesn't exist on first startup.
            System.out.println("WAL file not found, starting with a clean state.");
        }

        System.out.println("WAL replay finished.");
    }

    /**
     * A helper method to apply a log entry to the in-memory state.
     * This logic is used by the startup replay.
     */
    private void applyLogEntry(WALEntry entry) {
        switch (entry.operationType()) {
            case CREATE_TABLE -> {
                // Call the "Librarian" directly to avoid re-logging.
                performCreateTable(entry.tableName(), entry.partitionKeyName(), entry.sortKeyName());
            }
            case PUT_ITEM -> performPut(entry.tableName(), entry.item());
            case DELETE_ITEM -> {
                Key key = entry.item().getPrimaryKey();
                if (key != null) {
                    performDelete(entry.tableName(), key.getPartitionKey(), key.getSortKey());
                }
            }
            case DELETE_TABLE -> performDeleteTable(entry.tableName());
        }
    }

    // -------------------- Tables ------------------------------------

    private void performCreateTable(String tableName, String partitionKeyName, String sortKeyName) {
        tables.put(tableName, new Table(tableName, partitionKeyName, sortKeyName));
        System.out.println("Table '" + tableName + "' replayed/created successfully.");
    }

    public Table getTable(String tableName) {
        Table table = tables.get(tableName);

        if(table == null) {
            String message = String.format("Table '%s' not found", tableName);
            throw new TableNotFoundException(message);
        }

        return table;
    }

    public void createTable(String tableName, String partitionKeyName, String sortKeyName) {
        // Log the operation BEFORE changing the in-memory state.
        // We only log if the table doesn't already exist to avoid a cluttered log.
        if (!tables.containsKey(tableName)) {
            walService.log(WALEntry.forTable(tableName, partitionKeyName, sortKeyName));
            tables.put(tableName, new Table(tableName, partitionKeyName, sortKeyName));
            System.out.println("Table '" + tableName + "' created successfully.");
        } else {
            String message = String.format("A table with name '%s' already exists", tableName);
            throw new TableAlreadyExistsException(message);
        }
    }

    public void deleteTable(String tableName) {
        if(!tables.containsKey(tableName)) {
            String message = String.format("Table '%s' not found", tableName);
            throw new TableNotFoundException(message);
        }
        walService.log(WALEntry.forTableDeletion(tableName));
        performDeleteTable(tableName);
        System.out.printf("Table '%s' deleted successfully\n", tableName);
    }

    private void performDeleteTable(String tableName) {
        tables.remove(tableName);
    }

    // -------------------- Items ------------------------------------

    public Item putItem(String tableName, Item item) {
        Table table = getTable(tableName);
        String pkName = table.getPartitionKeyName();

        if(item.getAttributes().get(pkName) == null) {
            throw new PartitionKeyMissingException("Item is missing partition key " + pkName);
        }

        // is sort key optional? At the table level, yes.
        // At the item level, no — if the table defines one.
        String skName = table.getSortKeyName();
        if(skName != null && item.getAttributes().get(skName) == null) {
            throw new SortKeyMissingException("Item is missing sort key " + skName);
        }

        walService.log(WALEntry.forItem(OperationType.PUT_ITEM, tableName, item));
        return performPut(tableName, item);
    }

    public Optional<Item> getItem(String tableName, String partitionKey, String sortKey) {
        Table table = getTable(tableName);
        SortedMap<String, Item> partition = table.getItems().get(partitionKey);
        if (partition == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(partition.get(sortKey));
    }

    public void deleteItem(String tableName, String partitionKey, String sortKey) {
        Optional<Item> itemToDelete = getItem(tableName, partitionKey, sortKey);
        itemToDelete.ifPresent(item -> {
            walService.log(WALEntry.forItem(OperationType.DELETE_ITEM, tableName, item));
            performDelete(tableName, partitionKey, sortKey);
        });
    }

    /**
     * Private helper method that contains the actual logic for putting an item.
     * This avoids writing to the WAL again during a replay.
     */
    private Item performPut(String tableName, Item item) {
        Table table = getTable(tableName);
        String pkName = table.getPartitionKeyName();
        String skName = table.getSortKeyName();

        String partitionKey = item.getAttributes().get(pkName).toString();
        String sortKey = "SINGLE_KEY_ITEM";

        if(skName != null) {
            sortKey = item.getAttributes().get(skName).toString();
        }

        item.setPrimaryKey(new Key(partitionKey, sortKey));

        SortedMap<String, Item> partition = table.getItems()
                .computeIfAbsent(partitionKey, k -> new ConcurrentSkipListMap<>());

        partition.put(sortKey, item);
        return item;
    }

    /**
     * Private helper method that contains the actual logic for deleting an item.
     */
    private void performDelete(String tableName, String partitionKey, String sortKey) {
        Table table = getTable(tableName);
        SortedMap<String, Item> partition = table.getItems().get(partitionKey);

        if(partition != null) {
            partition.remove(sortKey);

            // Optional: if partition is now empty remove it to save memory
            if(partition.isEmpty()) {
                table.getItems().remove(partitionKey);
            }
        }
    }

    public Collection<Item> query(String tableName, String partitionKey, String startKey, String endKey) {
        Table table = getTable(tableName);

        SortedMap<String, Item> partition = table.getItems().get(partitionKey);

        if(partition == null) {
            // if partition doesnt exist, there are no items
            return new ArrayList<>(); // return an empty list
        }

        // if no range is specified return all items in partition
        if(startKey == null && endKey == null) {
            return partition.values();
        }

        // If a range is specified, use the highly efficient subMap method.
        // subMap returns a "view" of the original map, not a copy, which is very fast.
        if(endKey == null) {
            return partition.tailMap(startKey).values();
        }

        return partition.subMap(startKey, endKey).values();
    }
}
