const express = require('express');
const app = express();
const stockRoute = require('./routes/stock');
const logger = require('./middleware/logger');
const auth = require('./middleware/auth');

app.use(express.json());
app.use(logger);
app.use('/stock', auth, stockRoute);

const port = process.env.PORT || 3000;
app.listen(port, () => console.log(`Server started on port ${port}`));