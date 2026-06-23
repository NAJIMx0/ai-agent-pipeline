const { Model, DataTypes } = require('sequelize');
const sequelize = require('../config/database');

class Warehouse extends Model {}

Warehouse.init({
  id: {
    type: DataTypes.INTEGER,
    primaryKey: true,
    autoIncrement: true
  },
  name: {
    type: DataTypes.STRING
  },
  location: {
    type: DataTypes.STRING
  }
}, {
  sequelize,
  modelName: 'Warehouse'
});

module.exports = Warehouse;