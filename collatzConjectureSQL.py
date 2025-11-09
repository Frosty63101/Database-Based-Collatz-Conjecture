import os
import threading
import time
from queue import Empty, Queue

import psutil
from sqlalchemy import Boolean, Column, Float, Integer, create_engine, text
from sqlalchemy.orm import declarative_base, sessionmaker

Base = declarative_base()

class CollatzSequence(Base):
    __tablename__ = 'collatz_sequences'

    number = Column(Integer, primary_key=True)
    sequenceLength = Column('sequence_length', Integer)
    foundInDb = Column(Boolean, default=False)
    skippedSteps = Column(Integer, default=0)
    differenceSteps = Column(Integer, default=0)
    calcTimeMs = Column(Float, default=0.0)
    totalTimeS = Column(Float, default=0.0)
    memUse = Column(Float, default=0.0)
    cpuUse = Column(Float, default=0.0)
    dbSizeMb = Column(Float, default=0.0) 

sequenceLengths = {}
dataQueue = Queue(maxsize=10000)

def preloadFromDb(session, start, end):
    """
    Fetches rows in [start, end) range and stores them in memory cache.
    """
    results = session.query(CollatzSequence).filter(
        CollatzSequence.number >= start,
        CollatzSequence.number < end
    ).all()
    for row in results:
        sequenceLengths[row.number] = row.sequenceLength

def collatz(n, session):
    """
    Calculates the Collatz sequence length for a given number n.
    """
    originalN = n

    if n in sequenceLengths:
        return (originalN, sequenceLengths[n], True, sequenceLengths[n])

    if n % 500 == 0:
        preloadFromDb(session, max(1, n // 2), (n // 2) + 500)

    count = 0

    while n > 1:
        if n in sequenceLengths:
            subChainLen = sequenceLengths[n]
            count += subChainLen
            return (originalN, count, True, subChainLen)

        dbEntry = None
        if n < originalN:
            dbEntry = session.query(CollatzSequence).filter_by(number=n).first()
        if dbEntry:
            subChainLen = dbEntry.sequenceLength
            sequenceLengths[n] = subChainLen
            count += subChainLen
            return (originalN, count, True, subChainLen)

        if n % 2 == 0:
            n = n // 2
        else:
            n = 3 * n + 1
        count += 1

    return (originalN, count, False, 0)

def commitCollatzData(session):
    global newCollatzData
    if not newCollatzData:
        return

    entriesToAdd = []
    for numberValue, dataTuple in newCollatzData.items():
        seqLen, foundInDb, skippedSteps, calcTimeMs, totalTimeS = dataTuple
        entriesToAdd.append(
            CollatzSequence(
                number=numberValue,
                sequenceLength=seqLen,
                foundInDb=foundInDb,
                skippedSteps=skippedSteps,
                calcTimeMs=calcTimeMs,
                totalTimeS=totalTimeS
            )
        )
    session.add_all(entriesToAdd)
    session.commit()
    newCollatzData = {}

def dbWriterThread(sessionFactory, dataQueue: Queue, stopSignal):
    buffer = []
    flushInterval = 1.0
    lastFlushTime = time.time()
    proc = psutil.Process(os.getpid())
    dbPath = os.path.abspath("other/collatz/Collatz.db")

    while not stopSignal["stop"] or not dataQueue.empty():
        while True:
            try:
                dataItem = dataQueue.get_nowait()
                buffer.append(dataItem)
                if len(buffer) >= 5000:
                    break
            except Empty:
                break

        currentTime = time.time()
        if buffer and ((currentTime - lastFlushTime) >= flushInterval or len(buffer) >= 3000 or stopSignal["stop"]):
            startTime = time.perf_counter()
            memUsage = proc.memory_info().rss / (1024 * 1024)
            cpuUsage = psutil.cpu_percent(interval=None)
            try:
                dbSizeMb = os.path.getsize(dbPath) / (1024 * 1024)
            except FileNotFoundError:
                dbSizeMb = 0.0

            session = sessionFactory()
            entriesToAdd = []
            for numberValue, dataTuple in buffer:
                seqLen, foundInDb, skippedSteps, calcTimeMs, totalTimeS = dataTuple
                entriesToAdd.append(
                    CollatzSequence(
                        number=numberValue,
                        sequenceLength=seqLen,
                        foundInDb=foundInDb,
                        skippedSteps=skippedSteps,
                        differenceSteps=seqLen - skippedSteps,
                        calcTimeMs=calcTimeMs,
                        totalTimeS=totalTimeS,
                        memUse=memUsage,
                        cpuUse=cpuUsage,
                        dbSizeMb=dbSizeMb
                    )
                )
            try:
                with session.begin():
                    session.bulk_save_objects(entriesToAdd)
            except Exception as e:
                print(f"Write error: {e}")
            finally:
                session.close()
                flushCount = len(entriesToAdd)
                buffer.clear()
                lastFlushTime = currentTime
                endTime = time.perf_counter()
                elapsedTime = endTime - startTime
                print(f"Flushed {flushCount} entries in {elapsedTime:.2f}s, mem: {memUsage:.2f}MB, cpu: {cpuUsage:.2f}%, db size: {dbSizeMb:.2f}MB")
        else:
            time.sleep(0.05)

def createDatabase(dbFile):
    dbDir = os.path.dirname(dbFile)
    if dbDir and not os.path.exists(dbDir):
        os.makedirs(dbDir, exist_ok=True)

    engine = create_engine(
        f"sqlite:///{dbFile}",
        echo=False,
        execution_options={"compiled_cache": {}}
    )

    with engine.connect() as conn:
        conn.execute(text("PRAGMA journal_mode=WAL"))

    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)

def main():
    dbFile = "other/collatz/Collatz.db"
    SessionFactory = createDatabase(dbFile)
    mainSession = SessionFactory()
    psutil.cpu_percent(interval=None)

    n = mainSession.query(CollatzSequence.number).order_by(CollatzSequence.number.desc()).first()
    n = n.number + 1 if n else 1

    valCount = 1000000000
    startAll = mainSession.query(CollatzSequence.totalTimeS).order_by(CollatzSequence.number.desc()).first()
    startAll = time.perf_counter() - startAll.totalTimeS if startAll else time.perf_counter()

    stopSignal = {"stop": False}
    writerThread = threading.Thread(target=dbWriterThread, args=(SessionFactory, dataQueue, stopSignal), daemon=True)
    writerThread.start()
    
    time.sleep(5) 

    try:
        while n <= valCount:
            start = time.perf_counter()
            originalN, totalSteps, foundInDb, skippedSteps = collatz(n, mainSession)
            end = time.perf_counter()

            calcTimeMs = (end - start) * 1000
            totalTimeS = (end - startAll)

            dataQueue.put((n, (totalSteps, foundInDb, skippedSteps, calcTimeMs, totalTimeS)))
            sequenceLengths[n] = totalSteps

            
            if n % 20000 == 0:
                print(f"{n} => Steps: {totalSteps}, FoundInDb: {foundInDb}, Skipped: {skippedSteps}, highest found in db: {mainSession.query(CollatzSequence.number).order_by(CollatzSequence.number.desc()).first()}")
            
            n += 1
            
            if dataQueue.full():
                print("Queue is full, waiting for DB to catch up...")
                time.sleep(1.0)
            
    except KeyboardInterrupt:
        print('stopped at ', n)
        print("Interrupted. Waiting for DB to finish writing...")
        stopSignal["stop"] = True
        writerThread.join()
        mainSession.close()
        print("All done.")

    finally:
        stopSignal["stop"] = True
        writerThread.join()
        mainSession.close()
        print("All done.")

if __name__ == '__main__':
    main()
